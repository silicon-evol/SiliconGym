"""Incremental edits of one existing draft, not another EDA execution layer.

Action intents/results live privately in that Record. A per-Record lease
excludes competing editors. One durable container owner spans all commands;
sealing and EDA use the same boundary as direct submissions.
"""
from __future__ import annotations

from contextlib import ExitStack
from datetime import datetime, timedelta, timezone
import hashlib
import json
import os
import threading

from veriloggym._runtime import durable_process, resource_limits as budgets
from veriloggym._runtime import protocol_runtime as runtime
from veriloggym._runtime.record_store import checked_path, read_record
from veriloggym._runtime.file_io import read_document_bytes
from .completion_state import encode
from .remote import encode as bounded_encode
from .types import GymError, ModelContext

DEFAULT_POLICY = dict(seconds=600, action_bytes=256 * 1024,
                      output_bytes=256 * 1024, command_seconds=300, commands=False)


def policy(values=None):
    result = {**DEFAULT_POLICY, **(values or {})}
    if set(result) != set(DEFAULT_POLICY) or type(result['commands']) is not bool:
        raise GymError('invalid Agent policy')
    if any(type(v) is not int or v < 1 for k, v in result.items() if k != 'commands'):
        raise GymError('Agent budgets must be positive integers')
    return result


class AgentEditRound:
    @classmethod
    def open(cls, session, *, submission_id, item_index, round_index, generation_index, group_id,
             parent_submission_id=None, sample_id='', generation_id='', prompt=None, limits=None):
        runtime.require_safe_id('submission ID', submission_id)
        runtime.require_safe_id('Agent group ID', group_id)
        if (type(item_index) is not int or item_index not in session.workspaces
                or type(round_index) is not int or round_index < 0
                or type(generation_index) is not int or generation_index < 1
                or not isinstance(sample_id, str) or not isinstance(generation_id, str)):
            raise GymError('Agent round is outside the admitted batch')
        options = dict(submission_id=submission_id, item_index=item_index, round_index=round_index,
                       generation_index=generation_index, group_id=group_id,
                       parent_submission_id=parent_submission_id, sample_id=sample_id,
                       generation_id=generation_id, prompt=prompt, limits=policy(limits))
        options = json.loads(bounded_encode(options, options['limits']['action_bytes']))
        self = cls()
        self.session, self.options, self.lock = session, options, threading.RLock()
        self.digest = hashlib.sha256(encode(options)).hexdigest()
        self.progress = dict(admitted=False, phase='agent-reservation', evaluation_status='not-started')
        workspace, parent, cached = session._reserve_completion(submission_id, item_index, round_index,
            generation_index, parent_submission_id, self.digest, self.progress, group_id=group_id)
        self.control = session.controls[item_index]
        self.lease = ExitStack()
        try:
            directory = workspace.records_dir / submission_id
            self.lease.enter_context(session.gym._storage_writer(directory,
                guard=(directory / '.state/agent-edit').relative_to(session.gym.workspaces_root).as_posix(),
                admit=not directory.exists()))
            self.lease.enter_context(self.control.edit(submission_id, blocking=False))
            self._bind_record(workspace, parent, cached)
        except BaseException:
            self.close()
            session.records.pop(submission_id, None)
            raise
        return self

    def _bind_record(self, workspace, parent, cached):
        session, options = self.session, self.options
        submission_id = options['submission_id']
        self.record = (runtime.resolve_record(workspace.work_id, submission_id, session.gym.workspaces_root)
            if cached else session._prepare_completion_record(workspace, submission_id, options['group_id'],
                                                             options['generation_index'], parent, self.progress))
        self.context = ModelContext(session.batch.batch_id, session.batch.document['batch_index'],
            options['item_index'], options['round_index'], workspace.instance_id, workspace.definition_sha256,
            workspace.work_id, submission_id, options['parent_submission_id'], session.request_id)
        # Same rule as Gym.run: a Feedback composition for this item grants the Agent read-only access to its
        # candidate ancestors' published Feedback files (via /tools/feedback.py), frozen once per Record.
        if (workspace.instance_id in getattr(session, 'feedback_compositions', {})
                and options['parent_submission_id'] is not None):
            from dataclasses import replace
            from . import feedback_history
            index_path = checked_path(self.record.record_dir, feedback_history.INDEX_PATH, regular=False)
            sha = (runtime.sha256_file(index_path) if index_path.exists() else feedback_history.prepare_history(
                self.record, self.context, _ancestor_publications(session, options['parent_submission_id'])))
            self.context = replace(self.context, feedback_history_sha256=sha)
        self.directory = checked_path(self.record.record_dir, '.state/agent-edit', regular=False)
        self.directory.mkdir(mode=0o700, exist_ok=True)
        state_path = self.directory / 'session.json'
        if state_path.exists():
            self.state = self._read('session.json')
            if self.state['options'] != options or self.state['payload_sha256'] != self.digest:
                raise GymError('same Agent submission has different inputs')
        else:
            now = datetime.now(timezone.utc)
            deadline = min(now + timedelta(seconds=options['limits']['seconds']),
                           datetime.fromisoformat(self.control._read()['deadline']))
            self.state = dict(schema_version=1, options=options, payload_sha256=self.digest,
                status='editing', started_at=now.isoformat(),
                deadline=deadline.isoformat(),
                action_ids=[], output_bytes=0, end_reason=None, finish=None, resource_failure=None)
            self._write('session.json', self.state)
        if self.record.metadata['state'] == 'sealed' and self.state['status'] != 'sealed':
            if self.state['finish'] is None:
                raise GymError('candidate was sealed without a recorded Agent finish')
            self.state['status'] = 'sealed'  # Recover seal -> audit-publication interruption, never reopen.
            self._write('session.json', self.state)
        if self.state['status'] == 'editing' and parent and parent.get('round'):
            session.gym._write_previous_feedback(self.record, parent['round'])
        if self.state['status'] == 'sealed':
            if (self.record.record_dir / '.state/model-run.yaml').exists():
                self._verify_audit()
                # Reopening an already sealed candidate reserves it
                # temporarily too. Release that edit ownership after verifying
                # the original audit, just as seal() does; EDA is independent.
                self._release_edit()
            else:
                self.close()
        session.journal.attach(options['item_index'], workspace.work_id, submission_id)

    def _verify_audit(self):
        from .trajectory import read_agent_actions
        model = runtime.load_document(self.record.record_dir / '.state/model-run.yaml', 'model-run')
        return read_agent_actions(self.record, model['agent_edit'])

    def check_options(self, options):
        normalized = {**dict(parent_submission_id=None, sample_id='', generation_id='', prompt=None), **options}
        normalized['limits'] = policy(normalized.get('limits'))
        if normalized != self.options:
            raise GymError('same Agent submission has different inputs')

    @property
    def handle(self):
        return dict(request_id=self.session.request_id, submission_id=self.record.record_id,
                    payload_sha256=self.digest)

    def _read(self, name):
        data, _ = read_document_bytes(checked_path(self.directory, name), max_bytes=4 * 1024**2)
        return json.loads(data)

    def _write(self, name, value):
        path = checked_path(self.directory, name, regular=False)
        path.parent.mkdir(parents=True, exist_ok=True, mode=0o700)
        runtime.atomic_write_bytes(path, encode(value), mode=0o600)

    def status(self):
        with self.lock:
            return {**self.handle, 'status': self.state['status'], 'deadline': self.state['deadline'],
                    'actions': len(self.state['action_ids']), 'output_bytes': self.state['output_bytes'],
                    'end_reason': self.state['end_reason']}

    def expired(self):
        return self.state['status'] == 'editing' and datetime.now(timezone.utc) >= datetime.fromisoformat(self.state['deadline'])

    def action_result(self, action_id):
        runtime.require_safe_id('Agent action ID', action_id)
        with self.lock:
            saved = self._read('actions/' + action_id + '.json')
            public = None
            if self.state['status'] == 'sealed':
                public = next(row['result'] for row in self._verify_audit() if row['action_id'] == action_id)
            result = saved.get('result')
            if saved['action_id'] != action_id or hashlib.sha256(encode(saved['input'])).hexdigest() != saved['input_sha256']:
                raise GymError('Agent action input identity/hash mismatch')
            if result is not None:
                if hashlib.sha256(encode(result)).hexdigest() != saved['result_sha256']:
                    raise GymError('Agent action result hash mismatch')
                return public if self.state['status'] == 'sealed' else result
            return dict(action_id=action_id, status='uncertain', text='Action outcome needs recovery; not redispatched')

    def bash(self, *, action_id, command):
        runtime.require_safe_id('Agent action ID', action_id)
        if not isinstance(command, str) or not command.strip() or '\0' in command:
            raise GymError('Bash requires a nonempty command string without NUL')
        accepted = json.loads(bounded_encode(dict(kind='bash', arguments={'command': command}),
                                            self.options['limits']['action_bytes']))
        data = encode(accepted)
        if len(data) > self.options['limits']['action_bytes']:
            raise GymError('Agent action exceeds input budget')
        digest = hashlib.sha256(data).hexdigest()
        with self.lock, runtime.file_lock(self.record.record_lock):
            name = 'actions/' + action_id + '.json'
            target = checked_path(self.directory, name, regular=False)
            if target.exists():
                saved = self._read(name)
                if saved['input_sha256'] != digest:
                    raise GymError('same action ID has different inputs')
                return self.action_result(action_id)  # Never repeat a mutation.
            if self.lease is None or self.session.state.closed:
                raise GymError('Agent editor is closed; reopen its session before editing')
            if self.state['status'] != 'editing' or self.state['end_reason'] or self.expired():
                raise GymError('Agent round is closed or has exhausted its budget; finish the round')
            if read_record(self.session.gym.workspaces_root, self.context.work_id,
                           self.context.record_id).metadata['state'] != 'draft':
                raise GymError('sealed candidates cannot be edited')
            if (self.state['action_ids'] and
                    self._read('actions/' + self.state['action_ids'][-1] + '.json').get('result') is None):
                raise GymError('an earlier action is uncertain; finish the round before further editing')
            maximum = self.options['limits']['output_bytes']
            saved = dict(action_id=action_id, sequence=len(self.state['action_ids']), input_sha256=digest,
                         input=accepted, started_at=runtime.utc_now(), result=None, output_budget_bytes=maximum)
            self._write(name, saved)  # Intent before mutation; never replay an uncertain action.
            self.state['action_ids'].append(action_id)
            self._write('session.json', self.state)
            try:
                value = self._bash(accepted['arguments']['command'], action_id, maximum)
                result = dict(action_id=action_id, status='completed', **value)
                if value.get('process_status') in ('lost', 'failed') and not value.get('resource_failure'):
                    self.state['end_reason'] = 'nonzero-exit'
            except Exception as exc:
                saved['private_error'] = str(exc)[:4096]
                self._stop_container()
                self.state['end_reason'] = self.state['end_reason'] or 'nonzero-exit'
                result = dict(action_id=action_id, status='rejected', text='Agent action rejected: ' + type(exc).__name__)
            used = len(encode(result))
            if used > maximum:
                result = dict(action_id=action_id, status='rejected', text='Agent output budget exhausted')
                self.state['end_reason'] = 'resource-limit'
            charge = min(used, maximum)
            self.state['output_bytes'] += charge
            failure = (budgets.tree_violation(self.record.runfiles_dir, self.session.resource_limits)
                       or budgets.tree_violation(self.record.record_dir / 'agent/scratch', self.session.resource_limits))
            if failure:
                self.state.update(end_reason='resource-limit', resource_failure=failure)
            saved.update(finished_at=runtime.utc_now(), result=result,
                         result_sha256=hashlib.sha256(encode(result)).hexdigest(), output_charge_bytes=charge)
            self._write(name, saved)
            self._write('session.json', self.state)
            return result

    def prepare(self):
        """Start asynchronously; model generation need not wait for a container."""
        with self.lock:
            if not self.options['limits']['commands']:
                raise GymError('commands are disabled by the trusted deployment policy')
            if self.state['status'] != 'editing' or self.state['end_reason']:
                raise GymError('Agent round is not open for editing')
            executor = self.session.gym.agent_executor
            if not hasattr(executor, 'start') or not hasattr(executor, 'action_command'):
                raise GymError('interactive editing requires a managed Docker executor')
            remaining = (datetime.fromisoformat(self.state['deadline']) - datetime.now(timezone.utc)).total_seconds()
            if remaining <= 0:
                raise GymError('Agent round deadline has expired')
            executor.start(self.record, self.context, self.directory / 'container', timeout=remaining,
                           admission=getattr(self.session, 'agent_admission', None))
            return executor

    def _stop_container(self):
        job = self.directory / 'container'
        if not (job / 'request.json').exists():
            return
        result = self.session.gym.agent_executor.stop(job)
        if result and result['status'] in ('timed-out', 'lost', 'failed', 'exited'):
            # The round's lifetime process is meant to stay alive until our
            # cancellation. Any earlier exit is abnormal, even exit code zero.
            self.state['end_reason'] = ('resource-limit' if result.get('resource_failure') else
                                        'timed-out' if result['status'] == 'timed-out' else 'nonzero-exit')
            self.state['resource_failure'] = result.get('resource_failure')

    def _bash(self, command, action_id, maximum):
        executor = self.prepare()
        caps = executor.command_caps()
        job = self.directory / 'actions' / action_id
        output_dir = job / 'output'
        output_dir.mkdir(parents=True, exist_ok=False, mode=0o700)
        # Leave space for JSON escaping and status metadata in the bounded reply.
        command = executor.action_command(self.directory / 'container', command, output_dir, max(2, (maximum - 4096) // 6))
        remaining = (datetime.fromisoformat(self.state['deadline']) - datetime.now(timezone.utc)).total_seconds()
        if remaining <= 0:
            self._stop_container()
            raise GymError('Agent round deadline has expired')
        limits = {k: v for k, v in self.session.resource_limits.items() if k != 'address_space_bytes'}
        limits['log_bytes'] = maximum
        receipt = durable_process.run(job, budgets.process_arguments(command, limits),
            cwd=self.record.runfiles_dir, environment={'PATH': os.environ.get('PATH', '/usr/bin:/bin')},
            stdout=job / 'stdout.log', stderr=job / 'stderr.log',
            timeout=min(remaining, self.options['limits']['command_seconds']), resource_limits=limits,
            log_paths=(output_dir / 'stdout.log', output_dir / 'stderr.log'))
        output = {}
        if (output_dir / 'started.json').exists():
            for name in ('stdout', 'stderr'):
                with checked_path(output_dir, name + '.log').open('rb') as stream:
                    output[name] = stream.read(maximum).decode('utf-8', errors='replace')
        if receipt['status'] != 'exited' or not output:
            # An interrupted docker-exec client is NOT proof its children stopped.
            # End this round rather than guessing which free-Bash processes to replay.
            self._stop_container()
            self.state['end_reason'] = ('resource-limit' if receipt.get('resource_failure') else
                'timed-out' if receipt['status'] == 'timed-out' else 'nonzero-exit')
            self.state['resource_failure'] = receipt.get('resource_failure') or self.state['resource_failure']
        if not output:
            output = dict(stderr='Sandbox command failed or its outcome is uncertain')
        return dict(process_status=receipt['status'], exit_code=receipt['exit_code'],
                    timed_out=receipt['status'] == 'timed-out', service_caps=caps, output_source='agent-sandbox',
                    output_truncated=any(len(value.encode('utf-8')) >= max(1, (maximum - 4096) // 12) for value in output.values()),
                    **({'resource_failure': receipt['resource_failure']} if receipt.get('resource_failure') else {}), **output)

    def check_finish(self, *, finish_id, response='', _reason=None):
        """Validate before transport acceptance; do not close the draft yet."""
        runtime.require_safe_id('Agent finish ID', finish_id)
        if not isinstance(response, str) or len(response.encode()) > self.options['limits']['action_bytes']:
            raise GymError('Agent finish response exceeds budget')
        if _reason not in (None, 'timed-out', 'resource-limit', 'nonzero-exit'):
            raise GymError('invalid Agent finish reason')
        accepted = dict(finish_id=finish_id, response=response, reason=_reason)
        if self.state['finish'] is not None and self.state['finish'] != accepted:
            raise GymError('Agent round already has a different finish event')
        return accepted

    def request_seal(self, *, finish_id, response='', _reason=None, _accepted_at=None):
        """Persist the write barrier before queueing seal/evaluation work."""
        accepted = self.check_finish(finish_id=finish_id, response=response, _reason=_reason)
        with self.lock:
            if self.state['status'] != 'sealed' and (self.lease is None or self.session.state.closed):
                raise GymError('Agent editor is closed; reopen its session before sealing')
            if self.state['finish'] is not None and self.state['finish'] != accepted:
                raise GymError('Agent round already has a different finish event')
            if self.state['finish'] is None:
                # The trusted transport can recover acceptance -> write-barrier
                # interruption. Queue time is not extra model editing time.
                late = (self.expired() if _accepted_at is None else
                        datetime.fromisoformat(_accepted_at) >= datetime.fromisoformat(self.state['deadline']))
                self.state['end_reason'] = (_reason or self.state['end_reason'] or
                                            ('timed-out' if late else 'completed'))
                self.state.update(finish=accepted, status='closing')
                self._write('session.json', self.state)
            if self.state['status'] != 'sealed':
                # Final-EDA queueing is not extra editing time. Stop the round
                # here, before waiting for a completion worker or doing hashes.
                # A failed cleanup leaves a durable closing intent for retry.
                self._stop_container()
                self._write('session.json', self.state)
            return self.handle

    def seal(self, *, finish_id, response='', _reason=None):
        """Stop managed writers and seal the candidate without starting EDA."""
        with self.lock:
            self.request_seal(finish_id=finish_id, response=response, _reason=_reason)
            if self.state['status'] == 'sealed' and (self.record.record_dir / '.state/model-run.yaml').exists():
                self._verify_audit()
                self._release_edit()
                return self.handle
            self._stop_container()  # All background writers stop before seal/hash.
            for key in self.state['action_ids']:
                saved = self._read('actions/' + key + '.json')
                job = self.directory / 'actions' / key
                uncertain = saved['result'] is None
                if (job / 'request.json').exists():
                    if uncertain:
                        durable_process.cancel(job)
                        durable_process.wait(job)  # Owned writers must stop before seal.
                    if (job / 'resources.json').exists():
                        durable_process._cleanup_resources(job, durable_process.spec(job)['sha256'])
                if uncertain and self.state['end_reason'] == 'completed':
                    self.state['end_reason'] = 'nonzero-exit'
            if self.state.get('finished_at') is None:
                self.state['finished_at'] = datetime.now(timezone.utc).isoformat()
            if self.state['status'] != 'sealed':
                self.state['action_sha256'] = {key: read_document_bytes(
                    checked_path(self.directory, 'actions/' + key + '.json'), max_bytes=4 * 1024**2)[1]
                    for key in self.state['action_ids']}
            self._write('session.json', self.state)
            with runtime.file_lock(self.record.record_lock):
                record = runtime.resolve_record(self.context.work_id, self.context.record_id,
                                                self.session.gym.workspaces_root)
                candidate_hash = runtime._seal_record_locked(record)
                self.state['status'] = 'sealed'
                self._write('session.json', self.state)
                payload = dict(prompt=self.options['prompt'], response=response,
                    started=self.state['started_at'], finished=self.state['finished_at'],
                    elapsed=(datetime.fromisoformat(self.state['finished_at']) -
                             datetime.fromisoformat(self.state['started_at'])).total_seconds(),
                    group=self.options['group_id'], parent=self.options['parent_submission_id'],
                    sample_id=self.options['sample_id'], generation_id=self.options['generation_id'])
                _, state_hash = read_document_bytes(self.directory / 'session.json')
                self.session._save_model_completion(record, self.context, payload, self.digest, candidate_hash,
                    self.state['resource_failure'], agent_edit=dict(path='.state/agent-edit/session.json',
                        sha256=state_hash, action_count=len(self.state['action_ids']), end_reason=self.state['end_reason']))
            self._release_edit()
            return self.handle

    def _release_edit(self):
        self.close()
        if self.progress.get('owns_record'):
            with self.session.lock:
                self.session.records.pop(self.record.record_id, None)
                self.progress['owns_record'] = False

    def finish(self, *, finish_id, response='', _reason=None):
        """Trainer termination seals once and uses the original formal evaluator."""
        handle = self.seal(finish_id=finish_id, response=response, _reason=_reason)
        return self.session.evaluate_candidate(handle)

    def close(self):
        with self.lock:
            if self.lease is not None:
                self.lease.__exit__(None, None, None)
                self.lease = None


def _ancestor_publications(session, submission_id):
    """Published Feedback identities of the candidate ancestors, root first (as Gym.run accumulates them)."""
    from .request_outcomes import DEFAULT_CALL
    entries = []
    while submission_id is not None:
        admission = session.reservations.get(submission_id)
        if admission is None:
            raise GymError('Feedback history ancestor is not an admitted submission')
        record, context = session._sealed_candidate(submission_id, admission)
        state = session.gym.evaluator.query(record, context, DEFAULT_CALL, include_summary=True,
                                            registry=session.gym.registry, include_publication=True)
        if state.get('status') != 'completed' or state.get('publication') is None:
            raise GymError('Feedback history ancestor has no completed publication')
        entries.append(state['publication'])
        submission_id = record.metadata['parent_record_id']
    return entries[::-1]
