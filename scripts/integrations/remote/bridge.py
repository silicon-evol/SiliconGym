#!/usr/bin/env python3
"""Single-user SSH relay and trusted EDA-side session owner.

Run ``serve`` under the EDA manager's normal service/container lifecycle. SSH
invokes only ``call``; EOF/disconnect on that relay never owns evaluation. This
adapter stores accepted inputs in the existing request, uses the existing
ExternalCompletionSession and Evaluator, and has no EDA scheduler of its own.
"""
from __future__ import annotations

import argparse
from collections import Counter
from concurrent.futures import Future, ThreadPoolExecutor
from contextlib import contextmanager
import copy
from datetime import datetime, timezone
import hashlib
import inspect
import json
import os
from pathlib import Path
import socket
import socketserver
import stat
import sys
import threading
import time

if __package__ in (None, ''):
    sys.path.insert(0, str(Path(__file__).resolve().parents[3]))

from veriloggym.remote import (MAX_REQUEST, MAX_REPLY, AGENT_TOOLS, READ_ONLY_OPERATIONS,
                              agent_prompt, encode, read_frame, write_frame)
from veriloggym._runtime.file_io import read_document_bytes
from veriloggym._runtime.record_store import checked_path, atomic_write_bytes, utc_now
from veriloggym._runtime.request_faults import safe_error, observe
from veriloggym.contracts import require_safe_id


def _storage():
    # Serve-side only. The per-RPC `call` client must not load storage
    # accounting (and its resource limits) at startup.
    from veriloggym._runtime import storage_accounting
    return storage_accounting


def canonical_sha256(value):
    """sha256 of `encode(value)` with no transport budget, for local values that are bound by digest, never sent.

    A Dataset EDA snapshot with a `file:` Configuration per Instance holds that Configuration's bytes for every
    Instance and can exceed MAX_REPLY; the bytes hashed are the same as `encode` would produce.
    """
    digest = hashlib.sha256()
    for chunk in json.JSONEncoder(sort_keys=True, ensure_ascii=False, allow_nan=False,
                                  separators=(',', ':')).iterencode(value):
        digest.update(chunk.encode('utf-8'))
    return digest.hexdigest()


def read(path, maximum=MAX_REPLY):
    data, _ = read_document_bytes(checked_path(path.parent, path.name), max_bytes=maximum)
    return json.loads(data)


def write(path, document):
    checked_path(path.parent, path.name, regular=False)
    atomic_write_bytes(path, encode(document), mode=0o600)


def take(document, *keys):
    return {key: document[key] for key in keys if key in document}


def public_result(value):
    # The core result's round contains private configuration/source references.
    # Do not ship that structure or a raw Runtime/Request document to a trainer.
    result = take(value, 'schema_version', 'request_id', 'submission_id', 'item_index',
        'round_index', 'record_id', 'group_id', 'generation_index', 'parent_submission_id',
        'score', 'text', 'failure_kind', 'score_range', 'trajectory', 'eda_run_id', 'feedback_id', 'timing',
        'instance_id', 'definition_sha256', 'failure_policy', 'request_failure', 'work_id', 'call_id', 'selection',
        'batch_id', 'batch_index', 'dataset', 'dataset_usage', 'split', 'eda_scope', 'status', 'created_at', 'feedback_options')
    if 'items' in value:
        result['items'] = [public_result(row) for row in value['items']]
    if 'rounds' in value:
        result['rounds'] = [take(row, 'round_index', 'step_index', 'call_id', 'record_id', 'eda_run_id', 'score', 'text',
                                      'failure_kind', 'candidate_state_sha256', 'model_timing',
                                      'failure_policy', 'request_failure') for row in value['rounds']]
    if 'members' in value:
        result['members'] = [public_result(row) for row in value['members']]
    return result


SCORE_COMPONENTS_PATH = 'artifacts/score-components.json'
MAX_SCORE_COMPONENTS_BYTES = 64 * 1024


def score_components(root, work_id, record_id, eda_run_id):
    """{operation: {name: number}} published by this EDA Run's completed evaluators, or None.

    An evaluator may write a flat JSON mapping of named reward parts next to its score (artifact type
    `score-components`; ChipSeek's CDPO normalizes each part within a group). This only reads that file
    from the Record; it never computes, changes or replaces the score.

    Called under the service lock for every completed status, so it looks for the file first: an
    Execution without one (every CodeV Record) costs a directory listing, not a YAML parse.
    """
    import math
    import yaml
    for label, value in (('work ID', work_id), ('Record ID', record_id), ('EDA Run ID', eda_run_id)):
        require_safe_id(label, value)
    found = {}
    for path in sorted((Path(root) / work_id / 'records' / record_id).glob('executions/*/*/' + SCORE_COMPONENTS_PATH)):
        if path.is_symlink() or not path.is_file() or path.stat().st_size > MAX_SCORE_COMPONENTS_BYTES:
            continue
        execution = yaml.safe_load((path.parents[1] / 'execution.yaml').read_text(encoding='utf-8'))
        if (not isinstance(execution, dict) or execution.get('eda_run_id') != eda_run_id
                or execution.get('status') != 'completed'):
            continue
        values = json.loads(path.read_text(encoding='utf-8'))
        if (isinstance(values, dict) and values and all(
                isinstance(key, str) and type(item) in (int, float) and math.isfinite(item)
                for key, item in values.items())):
            found[execution['operation']] = values
    return found or None


def with_score_components(value, root, work_id=None):
    """Add `score_components` to every result row that names its Record and EDA Run (in place)."""
    if isinstance(value, dict):
        # A candidate result names its Workspace only inside its trajectory handle.
        trajectory = value.get('trajectory') if isinstance(value.get('trajectory'), dict) else {}
        work_id = value.get('work_id') or trajectory.get('work_id') or work_id
        if isinstance(work_id, str) and isinstance(value.get('record_id'), str) \
                and isinstance(value.get('eda_run_id'), str):
            try:
                components = score_components(root, work_id, value['record_id'], value['eda_run_id'])
            except (OSError, ValueError):
                components = None  # optional detail; the score itself is unaffected
            if components:
                value['score_components'] = components
        for key in ('items', 'rounds', 'members'):
            for row in value.get(key) or []:
                with_score_components(row, root, work_id)
    return value


class Bridge:
    """A transport adapter; one owner lease, bounded pending snapshots/workers."""
    read_only_operations = READ_ONLY_OPERATIONS
    def __init__(self, profile):
        self.profile = Path(profile).absolute()
        self.config = read(self.profile, 64 * 1024)
        allowed = {'schema_version', 'socket', 'workspaces_root', 'datasets', 'gym',
                   'jobs', 'stage_jobs', 'prepare_jobs', 'start_jobs', 'finish_jobs',
                   'agent_jobs', 'max_pending', 'max_sessions', 'upload_bytes', 'agent_policy', 'agent_sandbox', 'tool_limits',
                   'workspace_limits'}
        if set(self.config) - allowed or self.config.get('schema_version') != 1:
            raise ValueError('invalid remote deployment profile')
        self.profile_sha256 = hashlib.sha256(encode(self.config)).hexdigest()
        from veriloggym.agent_session import policy
        self.agent_policy = policy(self.config.get('agent_policy'))
        from veriloggym.completion_state import workspace_policy
        self.workspace_limits = workspace_policy(self.config.get('workspace_limits'))
        def path(value):
            source = Path(value)
            return source if source.is_absolute() else self.profile.parent / source
        self.root = path(self.config['workspaces_root']).absolute()
        self.socket = path(self.config['socket']).absolute()
        self.root.mkdir(parents=True, exist_ok=True)
        policy = self.config.get('gym', {}).get('storage_limits', {})
        if policy:
            _storage().start(self.root, policy)
        self.control = checked_path(self.root, '.requests/.remote', regular=False)
        with _storage().path_mutation(self.root, self.control, kind='directory'):
            self.control.mkdir(parents=True, exist_ok=True, mode=0o700)
        self.jobs = self.config.get('jobs', 4)
        self.stage_jobs = self.config.get('stage_jobs', self.jobs)
        self.agent_jobs = self.config.get('agent_jobs', self.jobs)
        self.max_pending = self.config.get('max_pending', 16)
        self.max_sessions = self.config.get('max_sessions', 128)
        self.upload_bytes = self.config.get('upload_bytes', 32 * 1024**2)
        if any(type(v) is not int or v < 1 for v in
               (self.jobs, self.stage_jobs, self.agent_jobs, self.max_pending, self.max_sessions, self.upload_bytes)):
            raise ValueError('remote budgets must be positive integers')
        from veriloggym._runtime.durable_process import admission_policy, lock
        selected = self.config.get('tool_limits')
        self.tool_admission = None
        if selected is not None:
            if not isinstance(selected, dict) or set(selected) - {'slots', 'memory_bytes', 'pids', 'directory'}:
                raise ValueError('invalid remote tool limits')
            # An explicit directory shares one slot set between relays (separate services and Workspace roots)
            # that declare the same directory and limits; by default each service has its own.
            shared = selected.get('directory')
            if shared is not None and (not isinstance(shared, str) or not Path(shared).is_absolute()):
                raise ValueError('a shared tool-slot directory must be an absolute path')
            self.tool_admission = admission_policy({**selected, 'slots': selected.get('slots', self.jobs),
                'directory': shared if shared is not None else str(self.control / 'tool-slots')})
        self.datasets, self.sessions = {}, {}
        self.guard = threading.RLock()
        self.lifecycle = threading.Condition(self.guard)
        self.active_calls, self.call_threads = 0, {}
        self.closing, self.closed = False, Future()
        self.session_users = {}
        self.preparing, self.session_preparations = {}, {}
        # Never acquire these while holding guard. They protect only lazy
        # construction / a Dataset's mutable admission caches, not RPC state.
        self.initialization_guard = threading.RLock()
        self.dataset_guards = {}
        self.prewarm_started = False
        self.prewarm_complete = False
        # Separate bounded CPU stages; no preparation can queue ahead of a
        # ready start/recovery. stage_jobs still bounds the independent
        # start/running and post/finish owner populations, not these threads.
        self.prepare_jobs = self.config.get('prepare_jobs', max(1, self.jobs // 2))
        self.start_jobs = self.config.get('start_jobs', max(1, self.jobs // 2))
        self.finish_jobs = self.config.get('finish_jobs', max(1, self.jobs - max(1, self.jobs // 2)))
        if any(type(v) is not int or v < 1 for v in
               (self.prepare_jobs, self.start_jobs, self.finish_jobs)):
            raise ValueError('remote stage budgets must be positive integers')
        self.postprocess_admission = admission_policy(dict(
            directory=str(self.control / 'postprocess-slots'), slots=self.finish_jobs))
        self.executor = ThreadPoolExecutor(max_workers=self.prepare_jobs, thread_name_prefix='remote-prepare')
        self.start_executor = ThreadPoolExecutor(max_workers=self.start_jobs, thread_name_prefix='remote-start')
        self.finish_executor = ThreadPoolExecutor(max_workers=self.finish_jobs, thread_name_prefix='remote-finish')
        self.work, self.dispatcher = {}, None
        self.work_counts = Counter()
        self.gym = None
        self.pending_bytes = 0
        self.pending_inputs = set()
        self.edit_handles = {}
        self.edit_faults = set()  # Stop repeated deadline errors without releasing live slots.
        for path in self.root.glob('.requests/request-*/.remote/edits/*.json'):
            handle = read(path, MAX_REQUEST)['handle']
            self.edit_handles[handle['submission_id'] + ':' + handle['request_id']] = handle
        # Restart does not start new work during a query. Pending inputs survive
        # for explicit resume; completed input bodies are discarded after commit.
        for source in self.root.glob('.requests/request-*/.remote/submissions/**/*.json'):
            if source.name.endswith('.fault.json'):
                continue
            value = read(source, MAX_REQUEST)
            self._remember_input(value)
        self.lease = lock(self.control / 'owner.lock', blocking=False)
        with _storage().path_mutation(self.root, self.control / 'owner.lock'):
            self.lease.__enter__()

    def _write(self, path, document, *, admit=False):
        if admit:
            _storage().check(self.root)
        with _storage().path_mutation(self.root, path):
            path.parent.mkdir(parents=True, exist_ok=True, mode=0o700)
            write(path, document)

    @contextmanager
    def _activity(self, request_id=None):
        thread = threading.get_ident()
        with self.lifecycle:
            active = (not self.closing and not (getattr(self, 'prewarm_started', False)
                                               and not self.prewarm_complete))
            if active:
                self.active_calls += 1
                self.call_threads[thread] = self.call_threads.get(thread, 0) + 1
                if request_id is not None:
                    self.session_users[request_id] = self.session_users.get(request_id, 0) + 1
        if not active:
            yield False
            return
        try:
            yield True
        finally:
            with self.lifecycle:
                self.active_calls -= 1
                self.call_threads[thread] -= 1
                if not self.call_threads[thread]:
                    del self.call_threads[thread]
                if request_id is not None:
                    self.session_users[request_id] -= 1
                    if not self.session_users[request_id]:
                        del self.session_users[request_id]
                self._trim_sessions()
                self.lifecycle.notify_all()

    def _trim_sessions(self):
        """Bound idle context FDs, not their durable admission/results."""
        for request_id, session in tuple(self.sessions.items()):
            if len(self.sessions) <= self.max_pending:
                break
            if (request_id in self.session_users or request_id in self.session_preparations
                    or any(key[0] == request_id for key in self.work)
                    or getattr(session, 'records', {}) or getattr(session, '_edits', {})
                    or session.completion_mode != 'independent'):
                continue
            session.close()
            del self.sessions[request_id]

    def _ensure_running(self):
        if self.closing:
            raise ValueError('remote bridge is closing')
        if getattr(self, 'prewarm_started', False) and not self.prewarm_complete:
            raise ValueError('remote startup prewarm has not completed')

    def _gym(self):
        with self.initialization_guard:
            return self._initialize_gym()

    def _initialize_gym(self):
        if self.gym is None:
            from veriloggym import Gym
            options = dict(self.config.get('gym', {}))
            if set(options) - {'deployment_path', 'resource_limits', 'storage_limits', 'eda_timeout_seconds'}:
                raise ValueError('unsupported remote Gym deployment option')
            if 'deployment_path' in options and not Path(options['deployment_path']).is_absolute():
                options['deployment_path'] = self.profile.parent / options['deployment_path']
            sandbox = self.config.get('agent_sandbox')
            if sandbox is not None:
                if set(sandbox) != {'provider', 'image'} or sandbox['provider'] != 'docker':
                    raise ValueError('unsupported Agent sandbox deployment')
                from veriloggym.agent import DockerAgentExecutor
                options['agent_executor'] = DockerAgentExecutor(sandbox['image'], resource_limits=options.get('resource_limits'))
            from veriloggym._runtime.eda_scheduler import ExternalOperationWorker
            options['operation_worker'] = ExternalOperationWorker(
                Path(__file__).resolve().parents[2] / 'operation_worker.py',
                options.get('eda_timeout_seconds'), admission=self.tool_admission,
                postprocess_admission=self.postprocess_admission)
            self.gym = Gym(workspaces_root=self.root, **options)
        return self.gym

    def _directory(self, request_id):
        require_safe_id('request ID', request_id)
        # Only requests opened by this bridge are accessible, not arbitrary
        # host records. The operator's private root is the single-user scope.
        directory = checked_path(self.root, '.requests/' + request_id, regular=False)
        saved = read(directory / '.remote/session.json', 64 * 1024)
        if saved['request_id'] != request_id:
            raise ValueError('remote session identity mismatch')
        return directory

    def _session(self, request_id):
        self._directory(request_id)
        # All construction/recovery rendezvous happens before taking guard.
        # The caller still rechecks transport authorization on every use.
        return self.sessions[request_id]

    def _prepare_session(self, request_id):
        with self.guard:
            self._ensure_running()
            directory = self._directory(request_id)
            if request_id in self.sessions:
                return self.sessions[request_id]
            if read(directory / '.remote/session.json', 64 * 1024)['profile_sha256'] != self.profile_sha256:
                raise ValueError('deployment changed; cannot resume the old session with new settings')
            future = self.session_preparations.get(request_id)
            owner = future is None
            if owner:
                future = self.session_preparations[request_id] = Future()
        if not owner:
            return future.result()  # Never wait while holding guard.
        session, published = None, False
        try:
            try:
                from veriloggym import ExternalCompletionSession
                session = ExternalCompletionSession.reopen(gym=self._gym(), request_id=request_id)
                with self.guard:
                    self._ensure_running()
                    self._own_session(session)
                    published = True
            finally:
                if session is not None and not published:
                    session.close()
        except BaseException as exc:
            with self.guard:
                future.set_exception(exc)
                self.session_preparations.pop(request_id)
            raise
        with self.guard:
            future.set_result(session)
            self.session_preparations.pop(request_id)
        return session

    def _own_session(self, session):
        session.tool_admission = self.tool_admission
        # Entire editing containers share the existing host resource admission
        # with EDA jobs. Agent concurrency itself is bounded at begin-edit.
        session.agent_admission = self.tool_admission
        self.sessions[session.request_id] = session

    def _open(self, args):
        # Own the JSON inputs while preparation is outside the service lock.
        payload = encode(args, MAX_REQUEST)
        args = json.loads(payload)
        require_safe_id('remote open ID', args['open_id'])
        request_id = 'request-' + args['open_id']
        require_safe_id('request ID', request_id)
        identity = self.control / ('open-' + args['open_id'] + '.json')
        digest = hashlib.sha256(payload).hexdigest()
        with self.guard:
            self._ensure_running()
            pending = self.preparing.get(args['open_id'])
            if pending is not None:
                previous, future, _ = pending
                if previous != digest:
                    raise ValueError('same open ID has different inputs/deployment')
                owner = False
            else:
                existing = identity.exists()
                if existing:
                    saved = read(identity, MAX_REQUEST)
                    if saved['payload_sha256'] != digest or saved['profile_sha256'] != self.profile_sha256:
                        raise ValueError('same open ID has different inputs/deployment')
                    directory = self.root / '.requests' / request_id
                    if not (directory / 'external-session.json').exists():
                        raise ValueError('interrupted session creation requires operator inspection; not replayed')
                else:
                    # An unfinished preparation that has not written intent yet
                    # consumes one slot; after intent it is already in the glob.
                    reserved = sum(not path.exists() for _, _, path in self.preparing.values())
                    if len(list(self.control.glob('open-*.json'))) + reserved >= self.max_sessions:
                        raise ValueError('remote session admission budget exceeded')
                future, owner = Future(), True
                self.preparing[args['open_id']] = (digest, future, identity)
        if not owner:
            return copy.deepcopy(future.result())
        try:
            result = self._prepare_open(args, request_id, identity, digest, existing)
        except BaseException as exc:
            with self.guard:
                future.set_exception(exc)
                self.preparing.pop(args['open_id'])
            raise
        with self.guard:
            future.set_result(result)
            self.preparing.pop(args['open_id'])
        return copy.deepcopy(result)

    def _dataset_resources(self, alias):
        """One authoritative constructor for lazy opens and startup prewarm.

        This caches only the Dataset's existing frozen inputs. In particular,
        selection/admission and storage checks are not replaced by a warmup
        receipt, and remain on the ordinary open path.
        """
        from veriloggym import VerilogGymDataset
        declaration = self.config['datasets'][alias]
        if not isinstance(declaration, dict) or set(declaration) - {'path', 'eda_config', 'feedback_compositions'}:
            raise ValueError('invalid server Dataset declaration')
        with self.initialization_guard:
            if alias not in self.datasets:
                options = {}
                for key in ('path', 'eda_config'):
                    if key in declaration:
                        source = Path(declaration[key])
                        options[key] = source if source.is_absolute() else self.profile.parent / source
                dataset = VerilogGymDataset(**options)
                self.datasets[alias] = dataset
                self.dataset_guards[alias] = threading.Lock()
            dataset, guard = self.datasets[alias], self.dataset_guards[alias]
        return dataset, guard, declaration

    def _dataset_batch(self, args):
        dataset, guard, declaration = self._dataset_resources(args['dataset'])
        # Preserve the old serialized mutation of this Dataset's private scope
        # caches. Other aliases/RPCs never wait with the Bridge guard held.
        with guard:
            batch = (dataset.select(split=args['split'], instance_ids=args['instance_ids'], batch_index=args['batch_index'])
                if args['instance_ids'] is not None else dataset.sample(split=args['split'],
                    batch_size=args['batch_size'], seed=args['seed'], batch_index=args['batch_index']))
        return batch, declaration

    def _prepare_service(self):
        """Default owners remain lazy; isolated owners may prepare pre-bind."""

    def prewarm(self, manifest):
        """Synchronously initialize declared, digest-bound inputs before bind.

        This is an operator-side startup method, NOT an RPC or an admission
        result. It never selects a batch, creates an open intent, or creates a
        session/candidate. A fresh service instance is required after failure;
        partially initialized caches are never retried as a successful warmup.
        """
        started = time.monotonic_ns()
        with self.guard:
            if (self.prewarm_started or self.active_calls or self.datasets or self.gym is not None
                    or self.sessions or self.preparing or self.pending_inputs or self.work or any(self.work_counts.values())
                    or any(self.control.glob('open-*.json'))
                    or any(self.root.glob('.requests/request-*'))):
                raise ValueError('prewarm requires a fresh unused service owner')
            self._ensure_running()
            self.prewarm_started = True
        # Own the startup declaration just as _open owns its RPC inputs. A
        # caller must not be able to mutate the expected binding during load.
        manifest = json.loads(encode(manifest, MAX_REQUEST))
        def sha(value):
            return (isinstance(value, str) and len(value) == 64
                    and all(c in '0123456789abcdef' for c in value))
        if (not isinstance(manifest, dict)
                or set(manifest) != {'schema_version', 'profile_sha256', 'datasets', 'files'}
                or type(manifest['schema_version']) is not int or manifest['schema_version'] != 1
                or not sha(manifest['profile_sha256'])
                or manifest['profile_sha256'] != self.profile_sha256
                or hashlib.sha256(encode(self.config)).hexdigest() != self.profile_sha256):
            raise ValueError('invalid or mismatched prewarm profile binding')
        aliases, files = manifest['datasets'], manifest['files']
        if (not isinstance(aliases, dict) or not 1 <= len(aliases) <= 128
                or any(not isinstance(alias, str) or alias not in self.config['datasets'] for alias in aliases)
                or not isinstance(files, dict) or not 1 <= len(files) <= 1024):
            raise ValueError('invalid or unknown prewarm Dataset alias/files')
        def source_path(value):
            if not isinstance(value, str) or not value:
                raise ValueError('invalid prewarm source path')
            path = Path(value)
            path = (path if path.is_absolute() else self.profile.parent / path).absolute()
            if '..' in path.parts:
                raise ValueError('prewarm source paths must be normalized')
            return checked_path(path.parent, path.name)
        bound_files = {}
        for name, digest in files.items():
            if not sha(digest):
                raise ValueError('invalid prewarm source digest')
            path = source_path(name)
            if path in bound_files:
                raise ValueError('duplicate prewarm source binding')
            bound_files[path] = digest
        required = {self.profile}
        for alias, expected in aliases.items():
            if (not isinstance(expected, dict) or set(expected) != {'id', 'sha256', 'eda_snapshot_sha256'}
                    or not isinstance(expected['id'], str) or not expected['id'] or not sha(expected['sha256'])
                    or (expected['eda_snapshot_sha256'] is not None and not sha(expected['eda_snapshot_sha256']))):
                raise ValueError('invalid prewarm Dataset metadata binding')
            declaration = self.config['datasets'][alias]
            if (not isinstance(declaration, dict)
                    or set(declaration) - {'path', 'eda_config', 'feedback_compositions'}
                    or 'path' not in declaration):
                raise ValueError('invalid server Dataset declaration')
            required.update(source_path(declaration[key]) for key in ('path', 'eda_config') if key in declaration)
            compositions = declaration.get('feedback_compositions', {})
            if not isinstance(compositions, dict):
                raise ValueError('invalid server feedback composition declaration')
            required.update(source_path(path) for path in compositions.values())
        deployment = self.config.get('gym', {}).get('deployment_path')
        if deployment is not None:
            required.add(source_path(deployment))
        if not required <= bound_files.keys():
            raise ValueError('prewarm manifest omits a declared source file')
        phases = []
        def phase(name, function):
            before = time.monotonic_ns()
            result = function()
            phases.append(dict(phase=name, duration_seconds=(time.monotonic_ns() - before) / 1e9))
            return result
        def verify_sources():
            # Full bytes, not stat/mtime, at both sides of initialization. The
            # frozen Dataset/EDA snapshot is checked independently below.
            for path, digest in bound_files.items():
                read_document_bytes(checked_path(path.parent, path.name),
                                    expected_sha256=digest, max_bytes=MAX_REQUEST)
            if (hashlib.sha256(encode(read(self.profile, 64 * 1024))).hexdigest() != self.profile_sha256
                    or hashlib.sha256(encode(self.config)).hexdigest() != self.profile_sha256):
                raise ValueError('deployment changed during prewarm')
        phase('verify-sources-before', verify_sources)
        metadata = {}
        for alias, expected in aliases.items():
            dataset, _, declaration = phase('dataset:' + alias, lambda: self._dataset_resources(alias))
            snapshot = dataset._eda_config
            observed = dict(id=dataset.dataset_id, sha256=dataset.sha256,
                eda_snapshot_sha256=(None if snapshot is None else canonical_sha256(snapshot)))
            if observed != expected:
                raise ValueError('prewarm Dataset metadata differs from its frozen binding: ' + alias)
            metadata[alias] = dict(**observed, declaration_sha256=hashlib.sha256(encode(declaration)).hexdigest())
        gym = phase('gym', self._gym)
        phase('storage-capacity', gym._check_storage_budget)
        phase('verify-sources-after', verify_sources)
        elapsed = (time.monotonic_ns() - started) / 1e9
        receipt = dict(schema_version=1, status='initialized-before-socket-bind', socket_ready=False,
            profile_sha256=self.profile_sha256, manifest_sha256=hashlib.sha256(encode(manifest)).hexdigest(),
            datasets=metadata, files={str(path): digest for path, digest in bound_files.items()},
            phases=phases, prewarm_elapsed_seconds=elapsed,
            clock_domain='linux-monotonic', completed_at=utc_now(),
            admission_cached=False, sessions_created=0, candidates_created=0,
            accounting='Include prewarm and owner setup in end-to-end cost; receipt is not a service-ready signal.')
        with self.guard:
            if self.closing:
                raise ValueError('remote bridge closed during startup prewarm')
            self.prewarm_complete = True
        return receipt

    def _prepare_open(self, args, request_id, identity, digest, existing):
        if existing:
            directory = self.root / '.requests' / request_id
            with self.guard:
                self._ensure_running()
                if not (directory / '.remote/session.json').exists():
                    self._write(directory / '.remote/session.json', dict(request_id=request_id,
                        open_id=args['open_id'], payload_sha256=digest, profile_sha256=self.profile_sha256))
            return self._inputs(self._prepare_session(request_id))
        from veriloggym import ExternalCompletionSession
        batch, declaration = self._dataset_batch(args)
        gym = self._gym()
        gym._check_storage_budget()
        compositions = {}
        for item in batch.items:
            source = declaration.get('feedback_compositions', {}).get(item['instance_id'])
            if source is not None:
                source = Path(source)
                compositions[item['instance_id']] = source if source.is_absolute() else self.profile.parent / source
        with self.guard:
            self._ensure_running()
            # Intent still precedes deterministic Request/Workspace creation.
            self._write(identity, dict(request_id=request_id, payload_sha256=digest,
                                 profile_sha256=self.profile_sha256, accepted_at=utc_now()), admit=True)
        session, published = None, False
        try:
            session = ExternalCompletionSession(gym=gym, batch=batch, adapter_id='remote-direct',
                model_identity=args['model_identity'], max_rounds=args['max_rounds'],
                candidates_per_round=args['candidates_per_round'], completion_mode=args['completion_mode'],
                _request_id=request_id, feedback_compositions=compositions, workspace_limits=self.workspace_limits)
            with self.guard:
                self._ensure_running()
                self._write(session.journal.directory / '.remote/session.json', dict(request_id=request_id,
                    open_id=args['open_id'], payload_sha256=digest, profile_sha256=self.profile_sha256))
                self._own_session(session)
                published = True
            return self._inputs(session)
        finally:
            if session is not None and not published:
                session.close()

    def _inputs(self, session):
        # Agent reads large/binary source trees on demand via Bash instead of
        # embedding an entire Design in a bounded JSON response.
        agent_enabled = self.agent_policy['commands']
        result = session.export_inputs(include_source_contents=not agent_enabled)
        if agent_enabled:
            result['tools'] = AGENT_TOOLS
            result['system_prompt'] = agent_prompt()
        return result

    @staticmethod
    def _queue_key(handle):
        return (handle['request_id'], handle['submission_id'])

    @staticmethod
    def _queue_path(directory, submission_id):
        require_safe_id('submission ID', submission_id)
        if submission_id.endswith('.fault'):
            raise ValueError('remote submission IDs cannot use the reserved .fault suffix')
        return checked_path(directory, '.remote/submissions/' + submission_id + '.json', regular=False)

    def _edit_inputs(self, handle):
        path = self._queue_path(self._directory(handle['request_id']), handle['submission_id'])
        return [self._input(read(path, MAX_REQUEST)['handle'])] if path.exists() else []

    def _input(self, args):
        directory = self._directory(args['request_id'])
        path = self._queue_path(directory, args['submission_id'])
        value = self._read_input(path)
        if value['handle'] != args:
            raise ValueError('remote completion handle mismatch')
        return path, value

    def _read_input(self, path):
        value = read(path, MAX_REQUEST)
        args = value['handle']
        require_safe_id('request ID', args['request_id'])
        expected = self._queue_path(self.root / '.requests' / args['request_id'], args['submission_id'])
        if path != expected:
            raise ValueError('accepted input path differs from its identity')
        if (value['completion'] is not None and hashlib.sha256(encode(value['completion'], MAX_REQUEST)).hexdigest()
                != args['payload_sha256']):
            raise ValueError('accepted upload hash mismatch')
        return value

    def _result(self, path, value):
        handle = value['handle']
        from veriloggym.completion_state import read_completion_result
        return read_completion_result(self.root, handle['request_id'], handle['submission_id'])

    def _schedule_if_ready(self, path, value):
        handle = value['handle']
        key = self._queue_key(handle)
        if self._result(path, value) is not None:
            self._compact(path, value)
            return handle
        if key in self.work:
            return handle
        if value['completion'] is None:
            raise ValueError('accepted input missing; cannot recover an uncertain outcome')
        return None

    def _schedule(self, path, value):
        ready = self._schedule_if_ready(path, value)
        if ready is not None:
            return ready
        handle = value['handle']
        key = self._queue_key(handle)
        if len(self.work) >= self.max_pending:
            raise ValueError('remote pending work budget exceeded; retry the SAME handle later')
        session = self._session(handle['request_id'])
        self.work[key] = dict(session=session, path=path, value=value, phase='prepare', call=None, task=None)
        self.work[key]['timing'] = dict(handle=handle, pid=os.getpid(), clock_domain='linux-monotonic',
            accepted_at=value.get('accepted_at'), accepted_monotonic_ns=value.get('accepted_monotonic_ns'),
            scheduled_monotonic_ns=time.monotonic_ns())
        if self.dispatcher is None:
            self.dispatcher = threading.Thread(target=self._dispatch_work, name='remote-dispatch', daemon=True)
            self.dispatcher.start()
        self.lifecycle.notify_all()
        return handle

    def _resume(self, args):
        with self.guard:
            path, value = self._input(args)
            ready = self._schedule_if_ready(path, value)
            if ready is not None:
                return ready
        self._prepare_session(args['request_id'])
        with self.guard:
            self._ensure_running()
            return self._schedule(*self._input(args))

    def _remember_input(self, value):
        key = self._queue_key(value['handle'])
        if value['completion'] is not None and key not in self.pending_inputs:
            self.pending_bytes += len(encode(value['completion'], MAX_REQUEST))
            self.pending_inputs.add(key)

    def _compact(self, path, value):
        current = read(path, MAX_REQUEST)
        if current['handle'] != value['handle']:
            raise ValueError('upload identity changed before cleanup')
        value = current
        if value['completion'] is not None:
            committed = False
            try:
                self._write(path, {**value, 'completion': None})
                committed = True
            finally:
                # Only an uncertain write needs a read-back. Release the old
                # upload once if cleanup committed; still propagate the fault.
                if committed or self._input(value['handle'])[1]['completion'] is None:
                    key = self._queue_key(value['handle'])
                    if key in self.pending_inputs:
                        self.pending_bytes -= len(encode(value['completion'], MAX_REQUEST))
                        self.pending_inputs.remove(key)

    def _prepare_evaluation(self, session, value):
        completion = value['completion']
        if 'agent_edit' in completion:
            edit = session.begin_edit(**completion['agent_edit']['options'])
            edit.request_seal(**completion['agent_edit']['finish'], _accepted_at=value['accepted_at'])
            candidate = edit.seal(**completion['agent_edit']['finish'])
        else:
            candidate = session.submit_candidate(**completion)
        return session.begin_evaluation(candidate)

    def _transition(self, work, **changes):
        """The lifecycle lock protects both the work row and capacity counts."""
        def charges():
            phase, task = work['phase'], work['task']
            return dict(running=int(phase in ('start', 'running')),
                        post=int(phase in ('post', 'finish')),
                        preparing=int(task == 'prepare'),
                        starting=int(task in ('start', 'recover')),
                        finishing=int(phase == 'finish' and task is not None))
        self.work_counts.subtract(charges())
        work.update(changes)
        self.work_counts.update(charges())

    def _dispatch_work(self):
        """Bounded indices over accepted inputs; restart still requires resume.

        Each Bridge owns its endpoint queue. Other endpoints and the Pool retain
        their existing cross-process resource/lease authority.
        """
        while True:
            failed = []
            with self.lifecycle:
                observed = [(key, work, work['call']) for key, work in self.work.items()
                            if work['phase'] in ('running', 'post') and work['task'] is None]
            hints = {}
            for key, work, call in observed:
                try:
                    ready = call.ready()
                    hints[key] = (ready, not ready and call.needs_recovery(),
                                  work['phase'] == 'running' and not ready and call.execution_released())
                except Exception as exc:
                    hints[key] = exc
            with self.lifecycle:
                counts = self.work_counts
                for key, hint in hints.items():
                    work = self.work.get(key)
                    if work is None or work['task'] is not None:
                        continue
                    if isinstance(hint, Exception):
                        work['error'] = hint
                    if (work['phase'] == 'running' and counts['post'] < self.stage_jobs
                            and ('error' in work or isinstance(hint, tuple) and (hint[0] or hint[2]))):
                        self._transition(work, phase='post')
                        work['timing']['post_monotonic_ns'] = time.monotonic_ns()
                for key, work in list(self.work.items()):
                    if work['task'] is not None:
                        continue
                    phase, hint = work['phase'], hints.get(key)
                    action = None
                    if phase == 'post' and counts['finishing'] < self.finish_jobs and (
                            'error' in work or isinstance(hint, tuple) and hint[0]):
                        action = 'finish'
                        self._transition(work, phase='finish')
                        work['timing']['finish_monotonic_ns'] = time.monotonic_ns()
                    else:
                        if phase == 'ready' and counts['running'] < self.stage_jobs and counts['starting'] < self.start_jobs:
                            action = 'start'
                            self._transition(work, phase='start')
                            work['timing']['start_queued_monotonic_ns'] = time.monotonic_ns()
                        elif phase == 'prepare' and counts['preparing'] < self.prepare_jobs:
                            action = 'prepare'
                        elif isinstance(hint, tuple) and hint[1] and counts['starting'] < self.start_jobs:
                            action = 'recover'
                    if action is not None:
                        # Mark the action under guard before dispatch, so even a
                        # very short task cannot be dispatched a second time.
                        self._transition(work, task=action)
                        executor = (self.finish_executor if action == 'finish' else
                                    self.executor if action == 'prepare' else self.start_executor)
                        try:
                            executor.submit(self._advance_work, key, work, action)
                        except BaseException as exc:
                            work['error'] = exc
                            failed.append((key, work))
                if self.closing and not self.work:
                    return
                self.lifecycle.wait(.2)
            for key, work in failed:
                try:
                    self._advance_work(key, work, 'failed')
                except BaseException:
                    # Match executor isolation if fault publication also fails.
                    # _advance_work's finally retires only this attempt; its
                    # accepted bytes remain for explicit same-handle recovery.
                    pass

    def _advance_work(self, key, work, action):
        session, path, value = work['session'], work['path'], work['value']
        try:
            if action == 'failed':
                raise work['error']
            if action == 'prepare':
                call = self._prepare_evaluation(session, value)
                with self.lifecycle:
                    self._transition(work, call=call, phase='ready')
                    work['timing']['prepared_monotonic_ns'] = time.monotonic_ns()
            elif action == 'start':
                work['timing']['start_enter_monotonic_ns'] = time.monotonic_ns()
                work['call'].start()
                with self.lifecycle:
                    self._transition(work, phase='running')
                    work['timing']['started_monotonic_ns'] = time.monotonic_ns()
            elif action == 'recover':
                work['call'].recover()
            else:
                if 'error' in work:
                    work['call'].fail(work['error'])
                work['call'].result()
                with self.guard:
                    self._compact(path, value)
                    self._transition(work, phase='done')
                    work['timing']['committed_monotonic_ns'] = time.monotonic_ns()
        except BaseException as exc:
            # Even a failed diagnostic write ends THIS scheduling attempt.
            # Accepted bytes remain for explicit same-handle recovery.
            with self.guard:
                self._transition(work, phase='done')
            if work['call'] is not None and action != 'finish':
                try:
                    work['call'].fail(exc)
                except Exception as failure:
                    exc = failure
            # Core admission/evaluation already writes its request fault when
            # admitted. Transport observations cannot create a reward.
            receipt = getattr(exc, 'gym_fault', None) or session.journal.observe_fault(exc,
                phase='remote-completion', submission_id=value['handle']['submission_id'],
                call_id=value['handle'].get('call_id', 'default'), evaluation_status='unknown')
            self._write(path.with_suffix('.fault.json'), dict(text=safe_error(exc, 'remote-completion'), receipt=receipt))
        finally:
            if work['phase'] == 'done':
                try:
                    work['timing']['finished_monotonic_ns'] = time.monotonic_ns()
                    self._write(path.parent.parent / 'timings' / path.name, work['timing'])
                except (OSError, ValueError):
                    pass  # Timing failure must not change a completed result.
            with self.lifecycle:
                self._transition(work, task=None)
                if work['phase'] == 'done':
                    self.work.pop(key, None)
                self.lifecycle.notify_all()

    def _submit(self, args):
        request_id, completion = args['request_id'], args['completion']
        from veriloggym import ExternalCompletionSession
        inspect.signature(ExternalCompletionSession.submit_candidate).bind(None, **completion)
        return self._accept_submission(request_id, completion)

    def _submission_budget(self, handle, data):
        if self._queue_key(handle) in self.work:
            raise ValueError('candidate already has an active call; query it before another call')
        if (self.pending_bytes + len(data) > self.upload_bytes
                or len(self.pending_inputs) >= self.max_pending):
            raise ValueError('remote upload/pending budget exceeded')

    def _accept_submission(self, request_id, completion):
        submission_id = (completion['agent_edit']['options']['submission_id']
                         if 'agent_edit' in completion else completion['submission_id'])
        require_safe_id('submission ID', submission_id)
        data = encode(completion, MAX_REQUEST - 1024)
        completion = json.loads(data)
        handle = dict(request_id=request_id, submission_id=submission_id,
                      payload_sha256=hashlib.sha256(data).hexdigest())
        with self.guard:
            self._ensure_running()
            directory = self._directory(request_id)
            path = self._queue_path(directory, submission_id)
            existing = path.exists()
            if existing:
                path, value = self._input(handle)
                ready = self._schedule_if_ready(path, value)
                if ready is not None:
                    return ready
            else:
                self._submission_budget(handle, data)
        self._prepare_session(request_id)
        if not existing:
            try:
                self._gym()._check_storage_budget()
            except Exception:
                # A concurrent SAME submission may have committed while this
                # caller scanned. Reading/retrying that receipt is not new use.
                with self.guard:
                    if path.exists():
                        self._ensure_running()
                        return self._accept_submission_locked(completion, data, handle)
                raise
        with self.guard:
            self._ensure_running()
            return self._accept_submission_locked(completion, data, handle)

    def _accept_submission_locked(self, completion, data, handle):
        request_id, submission_id = handle['request_id'], handle['submission_id']
        # Nothing read before the unlocked storage check authorizes this write.
        directory = self._directory(request_id)
        path = self._queue_path(directory, submission_id)
        session = self._session(request_id)
        edit = (session.begin_edit(**completion['agent_edit']['options'])
                if 'agent_edit' in completion else None)
        if edit is not None:
            edit.check_finish(**completion['agent_edit']['finish'])
        if path.exists():
            path, value = self._input(handle)
        else:
            options = completion['agent_edit']['options'] if edit is not None else completion
            if session._item_committed(options['item_index']):
                raise ValueError('batch item already finished')
            self._submission_budget(handle, data)
            value = dict(handle=handle, completion=completion)
            # Accepted input is the durable final-submit intent. Its timestamp
            # survives interruption before the write barrier is acknowledged.
            value['accepted_at'] = datetime.now(timezone.utc).isoformat()
            value['accepted_monotonic_ns'] = time.monotonic_ns()
            try:
                self._write(path, value, admit=True)
            except Exception:
                if path.exists():
                    self._remember_input(self._read_input(path))
                raise
            self._remember_input(value)
        if edit is not None:
            edit.request_seal(**completion['agent_edit']['finish'], _accepted_at=value['accepted_at'])
        return self._schedule(path, value)

    def _begin_edit(self, args):
        session = self._session(args['request_id'])
        options = dict(args['options'])
        if 'limits' in options:
            raise ValueError('Agent limits are chosen by the deployer, not the model')
        self._queue_path(session.journal.directory, options['submission_id'])
        key = options['submission_id'] + ':' + session.request_id
        if key not in self.edit_handles:
            active = 0
            for handle in self.edit_handles.values():
                saved = self._edit_receipt(handle)
                from veriloggym.trajectory import read_agent_edit
                active += read_agent_edit(self.root, saved['work_id'], handle, include_actions=False)['holds_edit_slot']
            if active >= self.agent_jobs:
                raise ValueError('Agent editing slots exhausted; retry the SAME submission later')
        options['limits'] = self.agent_policy
        edit = session.begin_edit(**options)
        source = session.journal.directory / '.remote/edits' / (edit.record.record_id + '.json')
        saved = dict(handle=edit.handle, options=edit.options, work_id=edit.context.work_id)
        if source.exists() and read(source, MAX_REQUEST) != saved:
            raise ValueError('Agent edit identity changed')
        if not source.exists():
            self._write(source, saved)
        self.edit_handles[edit.record.record_id + ':' + session.request_id] = edit.handle
        self.edit_faults.discard((session.request_id, edit.record.record_id))
        if (edit.state['status'] == 'editing' and not edit.state['end_reason']
                and options['limits']['commands'] and not edit.expired()):
            edit.prepare()  # Dispatch only; initial model generation need not wait.
        return edit.handle

    def _edit_receipt(self, handle):
        directory = self._directory(handle['request_id'])
        require_safe_id('Agent submission ID', handle['submission_id'])
        saved = read(directory / '.remote/edits' / (handle['submission_id'] + '.json'), MAX_REQUEST)
        if saved['handle'] != handle:
            raise ValueError('Agent edit handle mismatch')
        return saved

    def _edit(self, handle):
        saved = self._edit_receipt(handle)
        edit = self._session(handle['request_id']).begin_edit(**saved['options'])
        for _, submission in self._edit_inputs(handle):
            # Recover acceptance -> write-barrier interruption before returning
            # an editor to any Bash/status caller. The upload remains authority.
            completion = submission['completion']
            if completion is not None:
                if completion.get('agent_edit', {}).get('options') != saved['options']:
                    raise ValueError('accepted finish belongs to another Agent edit')
                edit.request_seal(**completion['agent_edit']['finish'], _accepted_at=submission['accepted_at'])
        return edit

    def _completed_edit(self, handle):
        """Read frozen actions without reopening Registry or an editing lease."""
        receipt = self._edit_receipt(handle)
        from veriloggym.trajectory import read_agent_edit
        snapshot = read_agent_edit(self.root, receipt['work_id'], handle)
        if snapshot['actions'] is None:
            return None
        inputs = [value['handle'] for _, value in self._edit_inputs(handle)]
        return dict(options=receipt['options'], status={**snapshot['status'],
            **({'completion': inputs[0], 'completions': inputs} if inputs else {})}, actions=snapshot['actions'])

    def _finish_edit(self, handle, finish):
        with self.guard:
            self._ensure_running()
            saved = self._edit_receipt(handle)
            completion = dict(agent_edit=dict(options=saved['options'], finish=finish))
            path = self._queue_path(self._directory(handle['request_id']), handle['submission_id'])
            accepted = None
            if path.exists():
                accepted = read(path, MAX_REQUEST)['handle']
                if hashlib.sha256(encode(completion, MAX_REQUEST)).hexdigest() != accepted['payload_sha256']:
                    raise ValueError('Agent round already has a different finish event')
        if accepted is not None:
            return self._resume(accepted)
        self._prepare_session(handle['request_id'])
        with self.guard:
            self._ensure_running()
            edit = self._edit(handle)
            edit.check_finish(**finish)
        return self._accept_submission(handle['request_id'], completion)

    def _check_pending(self, session, item_index):
        # Transport acceptance precedes core call admission. Do not finalize in
        # that gap, including after a worker fault or service restart.
        for request_id, submission_id in list(self.pending_inputs):
            if request_id != session.request_id:
                continue
            path = self._queue_path(session.journal.directory, submission_id)
            path, value = self._input(read(path, MAX_REQUEST)['handle'])
            completion = value['completion']
            options = completion['agent_edit']['options'] if 'agent_edit' in completion else completion
            if item_index is None or options['item_index'] == item_index:
                if self._result(path, value) is None:
                    raise ValueError('Workspace has an accepted unfinished call; resume it before final selection')
                self._compact(path, value)

    def expire_edits(self):
        """Service-owned deadlines survive client disconnect and service restart."""
        with self._activity() as active:
            if not active:
                return
            with self.guard:
                if len(self.work) >= self.max_pending:
                    return  # Owned commands have deadlines; apply backpressure.
                handles = list(self.edit_handles.values())
            for handle in handles:
                key = (handle['request_id'], handle['submission_id'])
                with self.guard:
                    if self.closing:
                        return
                    if key in self.edit_faults or key in self.work:
                        continue
                try:
                    self._prepare_session(handle['request_id'])
                    with self.guard:
                        if self.closing:
                            return
                        if key in self.edit_faults or key in self.work:
                            continue
                        edit = self._edit(handle)
                        if edit.state['status'] == 'sealed':
                            self.edit_handles.pop(handle['submission_id'] + ':' + handle['request_id'], None)
                            continue
                        if edit.state['status'] == 'closing':
                            # Accepted input owns recovery; keep its editing slot.
                            continue
                        reason = edit.state['end_reason'] or ('timed-out' if edit.expired() else None)
                    if reason in ('timed-out', 'resource-limit', 'nonzero-exit'):
                        # _finish_edit/storage/recovery never inherit guard.
                        self._finish_edit(handle, dict(finish_id='runtime-' + reason, response='', _reason=reason))
                except Exception as exc:
                    with self.guard:
                        self.edit_faults.add(key)
                        observe(exc, self.control / 'faults', phase='agent-deadline', origin='runtime',
                                identity=handle, private_directory=self.control / '.state/faults')

    def _status(self, path, value):
        args = value['handle']
        active = self._queue_key(args) in self.work
        if active:
            # No persisted result is exposed while our worker still owns it.
            # Every terminal/offline read below keeps its fresh verification.
            return dict(handle=args, status='running')
        result = self._result(path, value)
        if result is not None:
            self._compact(path, value)
            return dict(handle=args, status='completed', result=with_score_components(public_result(result), self.root))
        fault = path.with_suffix('.fault.json')
        fault_present = fault.exists()
        return dict(handle=args, status='fault' if fault_present else 'paused',
                    **({'error': read(fault, 64 * 1024)} if fault_present else {}))

    def dispatch(self, operation, args):
        request_id = (('request-' + args['open_id']) if operation == 'open' else
                      args.get('request_id', args.get('handle', {}).get('request_id')))
        with self._activity(request_id) as active:
            if not active:
                raise ValueError('remote bridge is closing')
            return self._dispatch(operation, args)

    def _dispatch(self, operation, args):
        if operation == 'open':
            return self._open(args)
        if operation == 'submit':
            return self._submit(args)
        if operation == 'finish-round':
            return self._finish_edit(args['handle'], take(args, 'finish_id', 'response', '_reason'))
        if operation == 'resume':
            return self._resume(args)
        if operation in {'inputs', 'begin-edit', 'finish'}:
            self._prepare_session(args['request_id'])
        # Never hold the service-wide lock during an untrusted command. The
        # Record lock serializes its editor, not unrelated queries.
        if operation in {'bash', 'action-result', 'edit-status'}:
            with self.guard:
                completed = self._completed_edit(args['handle'])
                if completed is not None:
                    if operation == 'edit-status':
                        return completed['status']
                    saved = next((row for row in completed['actions'] if row['action_id'] == args['action_id']), None)
                    if saved is None:
                        raise ValueError('no such action in the sealed round')
                    if operation == 'bash':
                        from veriloggym.completion_state import encode as completion_encode
                        digest = hashlib.sha256(completion_encode(dict(kind='bash',
                            arguments={'command': args['command']}))).hexdigest()
                        if digest != saved['input_sha256']:
                            raise ValueError('same action ID has different inputs')
                    return saved['result'] or dict(action_id=args['action_id'], status='uncertain',
                        text='Action outcome needs recovery; not redispatched')
            self._prepare_session(args['handle']['request_id'])
            with self.guard:
                edit = self._edit(args['handle'])
            if operation == 'bash':
                return edit.bash(**take(args, 'action_id', 'command'))
            if operation == 'action-result':
                return edit.action_result(args['action_id'])
            result = edit.status()
            inputs = [value['handle'] for _, value in self._edit_inputs(args['handle'])]
            if inputs:
                result.update(completion=inputs[0], completions=inputs)
            return result
        with self.guard:
            if operation == 'inputs':
                return self._inputs(self._session(args['request_id']))
            if operation == 'begin-edit':
                return self._begin_edit(args)
            if operation == 'status':
                return self._status(*self._input(args))
            if operation == 'finish':
                session = self._session(args['request_id'])
                self._check_pending(session, None if args['terminal_submission_id'] is None else args['item_index'])
                if args['terminal_submission_id'] is None and args['call_id'] != 'default':
                    raise ValueError('independent context closure does not select an evaluation')
                value = (session.finish_context() if args['terminal_submission_id'] is None
                         else session.finish_item(args['item_index'], args['terminal_submission_id'], call_id=args['call_id']))
                if args['terminal_submission_id'] is None:
                    # Persisted results remain queryable without an active
                    # Session owner FD or a lifetime group-management permit.
                    session.close()
                    self.sessions.pop(session.request_id, None)
                return with_score_components(public_result(value), self.root)
            self._directory(args['request_id'] if operation != 'trajectory' else self._trajectory_owner(args['handle']))
            if operation == 'request':
                from veriloggym.request_store import read_request
                value = read_request(args['request_id'], self.root)
                return {**take(value, 'request_id', 'status', 'timing', 'faults'),
                        'items': [take(row, 'item_index', 'instance_id', 'definition_sha256', 'status', 'timing', 'trajectory')
                                  for row in value['items']],
                        'feedback': (with_score_components(public_result(value['feedback']), self.root) if value['feedback'] else None)}
            if operation == 'trajectory':
                from veriloggym.trajectory import read_trajectory
                value = read_trajectory(args['handle'], self.root, include_diff=args['include_diff'])
                return {'handle': value['handle'], 'records': [dict(identity=take(row['identity'],
                    'record_id', 'parent_record_id', 'state', 'step_index', 'generation_group_id', 'generation_index',
                    'candidate_state_sha256', 'created_at', 'sealed_at'), diff=row['diff'],
                    **({'actions': row['agent_actions']} if 'agent_actions' in row else {}), eda_runs=[dict(
                        **take(run, 'eda_run_id', 'status', 'eda_scope'), executions=[dict(
                            identity=take(execution['identity'], 'execution_id', 'operation', 'status', 'configuration_sha256'),
                            feedback=take(execution['feedback'] or {}, 'score', 'text', 'failure_kind'))
                            for execution in run['executions']]) for run in row['eda_runs']]) for row in value['records']]}
            if operation == 'feedback-files':
                from veriloggym.feedback_packages import get_feedback_files, read_feedback_file
                options = take(args, 'item_index', 'round_index')
                if args['filename'] is None:
                    return get_feedback_files(args['request_id'], workspaces_root=self.root, **options)
                return read_feedback_file(args['request_id'], args['filename'], workspaces_root=self.root, **options)
            raise ValueError('unknown remote operation')

    def _trajectory_owner(self, handle):
        from veriloggym._runtime.record_store import read_record, read_document
        record = read_record(self.root, handle['work_id'], handle['terminal_record_id'])
        return read_document(record.record_dir, '.state/model-run.yaml', 'model-run')['context']['request_id']

    def reply(self, document, *, admission=True):
        response = dict(schema_version=1, call_id=document.get('call_id'),
                        request_sha256=hashlib.sha256(encode(document, MAX_REQUEST)).hexdigest())
        try:
            if (set(document) != {'schema_version', 'call_id', 'operation', 'arguments'}
                    or type(document['schema_version']) is not int or document['schema_version'] != 1):
                raise ValueError('invalid remote request envelope')
            require_safe_id('remote call ID', document['call_id'])
            if not isinstance(document['operation'], str) or not isinstance(document['arguments'], dict):
                raise ValueError('invalid remote operation arguments')
            keys = {
                'open': {'open_id', 'dataset', 'split', 'batch_size', 'seed', 'batch_index', 'instance_ids',
                         'max_rounds', 'candidates_per_round', 'completion_mode', 'model_identity'},
                'inputs': {'request_id'}, 'submit': {'request_id', 'completion'},
                'begin-edit': {'request_id', 'options'},
                'bash': {'handle', 'action_id', 'command'},
                'action-result': {'handle', 'action_id'}, 'edit-status': {'handle'},
                'finish-round': {'handle', 'finish_id', 'response', '_reason'},
                'status': {'request_id', 'submission_id', 'payload_sha256'},
                'resume': {'request_id', 'submission_id', 'payload_sha256'},
                'finish': {'request_id', 'item_index', 'terminal_submission_id', 'call_id'}, 'request': {'request_id'},
                'trajectory': {'handle', 'include_diff'},
                'feedback-files': {'request_id', 'item_index', 'round_index', 'filename'},
            }
            expected = keys.get(document['operation'])
            if set(document['arguments']) != expected:
                raise ValueError('unknown remote operation or unexpected argument fields')
            if not admission:
                # The framed identity-bound refusal is explicitly unadmitted.
                # It is not an unknown connection outcome or a candidate score.
                response.update(ok=False, error=dict(code='admission-busy', admitted=False,
                    text='Remote service capacity is busy; this call was not admitted'))
                return response
            response.update(ok=True, result=self.dispatch(document['operation'], document['arguments']))
            encode(response, MAX_REPLY)  # Fail before publishing a partial reply.
        except Exception as exc:
            receipt = observe(exc, self.control / 'faults', phase='remote-call', origin='runtime',
                identity={}, private_directory=self.control / '.state/faults')
            response.update(ok=False, error=dict(text=safe_error(exc, 'remote-call'), receipt=receipt))
            response.pop('result', None)
        return response

    def close(self):
        with self.lifecycle:
            if self.call_threads.get(threading.get_ident()):
                raise ValueError('cannot close the bridge from inside an active RPC')
            owner = not self.closing
            self.closing = True
            self.lifecycle.notify_all()
        if not owner:
            return self.closed.result()  # No guard held while another closer drains.
        try:
            with self.lifecycle:
                # Condition.wait_for releases the underlying RLock while waiting;
                # RPC finally/publish/worker compact can still acquire guard.
                self.lifecycle.wait_for(lambda: self.active_calls == 0)
                self.lifecycle.notify_all()
            if self.dispatcher is not None:
                self.dispatcher.join()
            self.executor.shutdown(wait=True)
            self.start_executor.shutdown(wait=True)
            self.finish_executor.shutdown(wait=True)
            for session in tuple(self.sessions.values()):
                session.close()
            self.lease.__exit__(None, None, None)
        except BaseException as exc:
            self.closed.set_exception(exc)
            raise
        self.closed.set_result(None)


class Server(socketserver.ThreadingUnixStreamServer):
    daemon_threads = True
    request_queue_size = 16
    def __init__(self, bridge):
        self.bridge = bridge
        self.connections = threading.BoundedSemaphore(bridge.jobs + 4)
        self.work_connections = threading.BoundedSemaphore(bridge.jobs)
        self.query_connections = threading.BoundedSemaphore(4)
        super().__init__(str(bridge.socket), Handler)

    def process_request(self, request, address):
        if not self.connections.acquire(blocking=False):
            self.shutdown_request(request)
            return
        super().process_request(request, address)

    def service_actions(self):
        self.bridge.expire_edits()

    def process_request_thread(self, request, address):
        try:
            super().process_request_thread(request, address)
        finally:
            self.connections.release()


class Handler(socketserver.StreamRequestHandler):
    def handle(self):
        self.connection.settimeout(30)
        try:
            document = read_frame(self.rfile, MAX_REQUEST)
            if self.rfile.read(1):
                raise ValueError('trailing input frame data')
            slots = (self.server.query_connections if document.get('operation') in self.server.bridge.read_only_operations
                     else self.server.work_connections)
            # Class admission is nonblocking: rejected uploads cannot leave
            # waiting handler threads occupying the query connection reserve.
            if slots.acquire(blocking=False):
                try:
                    write_frame(self.wfile, self.server.bridge.reply(document), MAX_REPLY)
                finally:
                    slots.release()
            else:
                write_frame(self.wfile, self.server.bridge.reply(document, admission=False), MAX_REPLY)
        except (OSError, ValueError):
            # An incomplete upload is never admitted or persisted as a candidate.
            pass


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('mode', choices=('serve', 'call'))
    parser.add_argument('--profile', type=Path, required=True)
    parser.add_argument('--timeout-seconds', type=int, default=900,
                        help='bounded call-to-owner wait, including cold Dataset admission (not EDA timeout)')
    args = parser.parse_args()
    if not 1 <= args.timeout_seconds <= 3600:
        parser.error('--timeout-seconds must be between 1 and 3600')
    if args.mode == 'call':
        config = read(args.profile.absolute(), 64 * 1024)
        path = Path(config['socket'])
        if not path.is_absolute():
            path = args.profile.absolute().parent / path
        document = read_frame(sys.stdin.buffer, MAX_REQUEST)
        if sys.stdin.buffer.read(1):
            raise ValueError('trailing input')
        with socket.socket(socket.AF_UNIX, socket.SOCK_STREAM) as channel:
            channel.settimeout(args.timeout_seconds)
            channel.connect(str(path))
            with channel.makefile('rwb') as stream:
                write_frame(stream, document, MAX_REQUEST)
                channel.shutdown(socket.SHUT_WR)
                reply = read_frame(stream, MAX_REPLY)
        write_frame(sys.stdout.buffer, reply, MAX_REPLY)
        return
    bridge = Bridge(args.profile)
    bound = False
    try:
        bridge._prepare_service()
        parent = bridge.socket.parent
        parent.mkdir(parents=True, exist_ok=True, mode=0o700)
        checked_path(parent, bridge.socket.name, regular=False)
        if parent.stat().st_uid != os.getuid() or stat.S_IMODE(parent.stat().st_mode) & 0o077:
            raise ValueError('remote socket requires an owner-only directory')
        if bridge.socket.exists():
            if not stat.S_ISSOCK(bridge.socket.lstat().st_mode) or bridge.socket.stat().st_uid != os.getuid():
                raise ValueError('refusing to replace a non-socket path')
            with socket.socket(socket.AF_UNIX, socket.SOCK_STREAM) as probe:
                try:
                    probe.connect(str(bridge.socket))
                except ConnectionRefusedError:
                    pass
                else:
                    raise ValueError('another service is using this socket')
            bridge.socket.unlink()  # Only an operator-owned, inactive socket.
        with Server(bridge) as server:
            bound = True
            bridge.socket.chmod(0o600)
            server.serve_forever()
    finally:
        bridge.close()
        if bound:
            bridge.socket.unlink(missing_ok=True)


if __name__ == '__main__':
    main()
