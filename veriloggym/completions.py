"""Trusted external-trainer boundary over the existing Dataset/Record runtime.

The trainer owns generation, candidate selection and optimizer updates. This
session owns admitted Instance identity, forced seal, EDA and public results.
The external session can reconnect from saved request identities; it is not an
optimizer supervisor or an authenticated remote service.
"""
from __future__ import annotations

import copy
from contextlib import ExitStack, closing, contextmanager, nullcontext
import hashlib
import json
from pathlib import Path
import shutil
import threading
from typing import Any, Mapping

from typing import TYPE_CHECKING

from .types import DatasetBatch, GymError, ModelContext
from veriloggym._runtime import protocol_runtime as runtime
from veriloggym._runtime.evaluation_plan import ConfigurationSelection
from veriloggym._runtime import resource_limits as budgets
from veriloggym._runtime import file_io
from veriloggym._runtime.record_store import checked_path, read_record
from .contracts import normalize_eda_scope
from .request_outcomes import DEFAULT_CALL, call_path

if TYPE_CHECKING:
    from .api import Gym
from .request_store import RequestJournal
from . import eda_config, feedback_history
from .completion_state import CompletionState, WorkspaceControl, workspace_policy, encode
from veriloggym._runtime.request_faults import safe_error


class CompletionCall:
    """Keep Session busy ownership until its one evaluation is committed."""
    def __init__(self, *, resources=None, evaluation=None, commit=None, value=None):
        self.resources = resources if resources is not None else ExitStack()
        self.evaluation, self.commit = evaluation, commit
        self.guard = threading.RLock()
        self.completed, self.closed = evaluation is None, False
        self.value, self.error = value, None

    def ready(self):
        return self.completed or self.evaluation.ready()

    def needs_recovery(self):
        return not self.completed and self.evaluation.needs_recovery()

    def start(self):
        if not self.completed:
            self.evaluation.start()
        return self

    def execution_released(self):
        return self.completed or self.evaluation.execution_released()

    def recover(self):
        return self.evaluation.recover()

    def result(self):
        with self.guard:
            if self.completed:
                if self.error is not None:
                    raise self.error
                return copy.deepcopy(self.value)
            if self.closed:
                raise GymError('completion call was closed; reconnect the original submission')
            try:
                with self.resources:
                    self.value = self.commit(*self.evaluation.result())
                return copy.deepcopy(self.value)
            except BaseException as exc:
                self.error = exc
                raise
            finally:
                self.completed = True
                self.close()

    def close(self):
        with self.guard:
            if not self.closed:
                self.closed = True
                try:
                    if self.evaluation is not None:
                        self.evaluation.close()
                finally:
                    self.resources.close()

    def fail(self, error):
        """Preserve the original admitted-call fault and busy cleanup on handoff failure."""
        with self.guard:
            try:
                with self.resources:
                    raise error
            except BaseException as exc:
                self.error = exc
                raise
            finally:
                self.completed = True
                self.close()


class ExternalCompletionSession:
    """One admitted batch, multiple externally generated sibling candidates.

    ``files`` is a complete candidate replacement, not an implicit patch. A
    malformed/empty generated candidate is still sealed and evaluated as a
    candidate failure. API/authorization errors reject the call before mutation.
    """

    def __init__(self, *, gym: Gym, batch: DatasetBatch, adapter_id: str,
                 model_identity: Mapping[str, Any], max_rounds: int = 2,
                 candidates_per_round: int = 4, include_candidate_diff: bool = True,
                 completion_mode: str = 'selected-branch', operation_limiter=None,
                 _request_id: str | None = None, feedback_compositions: Mapping[str, Any] | None = None,
                 workspace_limits: Mapping[str, int] | None = None):
        gym._validate_batch(batch)
        runtime.require_safe_id('external adapter ID', adapter_id)
        if completion_mode not in ('selected-branch', 'independent'):
            raise GymError('unknown external completion mode')
        if type(max_rounds) is not int or max_rounds < 1 or type(candidates_per_round) is not int or candidates_per_round < 1:
            raise GymError('external session round/candidate counts must be positive integers')
        self.gym, self.batch = gym, DatasetBatch(copy.deepcopy(batch.document))
        self.adapter_id, self.model_identity = adapter_id, copy.deepcopy(dict(model_identity))
        self.max_rounds, self.candidates_per_round = max_rounds, candidates_per_round
        self.workspace_limits = workspace_policy(workspace_limits)
        self.include_diff = include_candidate_diff
        self.resource_limits = copy.deepcopy(gym.resource_limits)
        # Host-local concurrency policy, not a model/Instance/score setting.
        # Record preparation and result publication do not occupy EDA slots.
        self.operation_limiter = operation_limiter
        from .feedback_packages import read_composition
        self.feedback_compositions = {key: read_composition(value) for key, value in (feedback_compositions or {}).items()}
        if set(self.feedback_compositions) - {item['instance_id'] for item in batch.items}:
            raise GymError('external Feedback composition is outside the admitted batch')
        self.lock = threading.RLock()
        self.results, self.records, self.finished = {}, {}, {}
        self._reservation_uncertain = set()
        self.slots = set()
        gym.workspaces_root.mkdir(parents=True, exist_ok=True)
        self._configurations = (gym._prepare_configurations(self.batch)
                                if "eda_config" in self.batch.document else {})
        self.journal = RequestJournal(gym.workspaces_root, self.batch.document, adapter_id,
            {'max_rounds': max_rounds, 'stop_score': None, 'jobs': len(batch.items),
             'operation_jobs': 1, 'model_timeout_seconds': None,
             'feedback_options': {'include_candidate_diff': include_candidate_diff},
             'resource_limits': self.resource_limits, 'storage_limits': gym.storage_limits,
             'workspace_limits': self.workspace_limits}, request_id=_request_id)
        self.request_id = self.journal.request_id
        self.completion_mode = completion_mode
        self.reservations = {}
        self.workspaces = {}
        self.controls = {}
        self.state = None
        try:
            gym._check_storage_budget()
            self.state = CompletionState(self.journal.directory)
            self._initialize_workspaces()
        except Exception as exc:
            receipt = self.journal.observe_fault(exc, phase='external-session-create', evaluation_status='not-started')
            try:
                self.journal.fail(exc)
            except Exception:
                # The immutable fault is independently queryable if the
                # mutable request index cannot be updated.
                pass
            finally:
                if self.state is not None:
                    self.state.close()
            raise GymError(safe_error(exc, 'external-session-create'), request_id=self.request_id,
                           request_fault=receipt) from exc

    def _initialize_workspaces(self):
        if self.completion_mode == 'independent':
            self.journal.document['completion_mode'] = self.completion_mode
            self.journal._write()
        for item in self.batch.items:
            index = item['item_index']
            self.journal.start_item(index)
            entry = self.gym.registry.instances[item['instance_id']]
            workspace = self.gym._create_workspace(entry)
            work_id = workspace.work_id
            self.workspaces[index] = workspace
            self.controls[index] = WorkspaceControl(self.workspaces[index], self.request_id, self.workspace_limits, create=True)
            self.journal.attach(index, work_id)
        self.state.write('external-session.json', {'schema_version': 1, 'request_id': self.request_id,
            'batch': self.batch.document, 'adapter_id': self.adapter_id, 'model_identity': self.model_identity,
            'max_rounds': self.max_rounds, 'candidates_per_round': self.candidates_per_round,
            'include_candidate_diff': self.include_diff, 'completion_mode': self.completion_mode,
            'feedback_compositions': self.feedback_compositions,
            'workspaces': {str(k): v.work_id for k, v in self.workspaces.items()}})

    @classmethod
    def reopen(cls, *, gym: Gym, request_id: str, operation_limiter=None):
        """Resume one exclusively-owned session; resubmit identical inputs.

        Already-dispatched EDA reconnects to the same owner. A dispatch missing
        its owner envelope is an explicit infrastructure error, never a retry
        that silently creates another EDA Run. Optimizer state is out of scope.
        """
        runtime.require_safe_id('request ID', request_id)
        self = cls.__new__(cls)
        directory = checked_path(gym.workspaces_root, '.requests/' + request_id + '/external-session.json').parent
        self.state = CompletionState(directory)
        try:
            saved = self.state.read('external-session.json')
            self.batch = DatasetBatch(saved['batch'])
            gym._validate_batch(self.batch)
            self._configurations = eda_config.select(self.batch.document)
            self.gym, self.request_id = gym, request_id
            self.operation_limiter = operation_limiter
            self.journal = RequestJournal.reopen(gym.workspaces_root, request_id)
            self.resource_limits = budgets.resolve(self.journal.document['run_options']['resource_limits'])
            if self.resource_limits != gym.resource_limits:
                raise GymError('reopened session resource budget differs from the frozen request')
            if self.journal.document['run_options'].get('storage_limits', {}) != gym.storage_limits:
                raise GymError('reopened session storage budget differs from the frozen request')
            if saved['request_id'] != request_id or saved['batch'] != self.journal.document['batch']:
                raise GymError('saved external session/request identity mismatch')
            if (saved['adapter_id'] != self.journal.document['model_adapter_id']
                    or saved['completion_mode'] != self.journal.document.get('completion_mode', 'selected-branch')):
                raise GymError('saved external session mode/adapter mismatch')
            self.adapter_id, self.model_identity = saved['adapter_id'], saved['model_identity']
            self.max_rounds, self.candidates_per_round = saved['max_rounds'], saved['candidates_per_round']
            self.workspace_limits = workspace_policy(self.journal.document['run_options']['workspace_limits'])
            self.include_diff, self.completion_mode = saved['include_candidate_diff'], saved['completion_mode']
            self.feedback_compositions = saved.get('feedback_compositions', {})
            self.lock = threading.RLock()
            self.workspaces = {int(k): runtime.resolve_workspace(v, gym.workspaces_root) for k, v in saved['workspaces'].items()}
            if set(self.workspaces) != {item['item_index'] for item in self.batch.items}:
                raise GymError('saved external Workspace set differs from its batch')
            for item in self.batch.items:
                workspace = self.workspaces[item['item_index']]
                if (workspace.instance_id != item['instance_id'] or workspace.definition_sha256 != item['definition_sha256']):
                    raise GymError('saved Workspace does not belong to the admitted Instance')
            self.controls = {index: WorkspaceControl(workspace, request_id, self.workspace_limits)
                             for index, workspace in self.workspaces.items()}
            self.records, self.results, self.finished, self.slots = {}, {}, {}, set()
            self._reservation_uncertain = set()
            self.reservations = self.state.submissions()
            for key, value in self.reservations.items():
                self.slots.add((value['slot'][0], value['group_id'], value['slot'][2]))
                if value.get('result') is not None:
                    result = value['result']
                    if (result['submission_id'] != key or result['request_id'] != request_id
                            or [result[k] for k in ('item_index', 'round_index', 'generation_index')] != value['slot']
                            or result['trajectory']['work_id'] != self.workspaces[value['slot'][0]].work_id):
                        raise GymError('saved result does not belong to its reservation/session')
                    self.results[key] = (value['payload_sha256'], value['result'])
            if self.journal.document['status'] == 'completed':
                from .request_store import read_request
                self.finished = {item['item_index']: item for item in read_request(request_id, gym.workspaces_root)['feedback']['items']}
            else:
                # Per-item completion is durable before the final batch commit.
                # Reconstruct from the existing journal and candidate receipts;
                # reopening must not permit choosing another terminal branch.
                for item in self.journal.document['items']:
                    if item['status'] != 'completed':
                        continue
                    index = item['item_index']
                    terminal = item['trajectory']['terminal_record_id']
                    result = self._selected_result(index, terminal, item['selection']['call_id'])
                    result.update(request_id=request_id, timing=copy.deepcopy(item['timing']),
                                  trajectory=copy.deepcopy(item['trajectory']))
                    self.finished[index] = result
            return self
        except BaseException:
            self.state.close()
            raise

    def close(self):
        """Release open edit sessions and the session-owner lease after evaluation threads exit."""
        for edit in getattr(self, '_edits', {}).values():
            edit.close()
        self.state.close()

    def _check_result(self, result):
        from .completion_state import read_completion_result
        if read_completion_result(self.gym.workspaces_root, self.request_id, result['submission_id']) != result:
            raise GymError('saved completion differs from the checked result')

    def export_inputs(self, *, max_bytes: int = 8 * 1024 * 1024,
                      max_files: int = 4096, include_source_contents: bool = True) -> dict[str, Any]:
        """Export declared public text, without requiring a trainer-side Registry.

        Bounds cover total UTF-8 file bytes and file entries across the batch.
        Transport framing has its own bound. Read and hash each file once;
        reject links anywhere in the source path and never traverse private
        Instance contents merely because they are next to a public file.
        """
        if any(type(value) is not int or value < 1 for value in (max_bytes, max_files)):
            raise GymError('public input limits must be positive integers')
        if type(include_source_contents) is not bool:
            raise GymError('include_source_contents must be Boolean')
        total_bytes = file_count = 0

        def public_file(path, guest, purpose, expected_sha256=None):
            nonlocal total_bytes, file_count
            if file_count >= max_files:
                raise GymError('public input file count exceeds the export budget')
            path = checked_path(runtime.REPO_ROOT, path.relative_to(runtime.REPO_ROOT).as_posix())
            data, digest = file_io.read_document_bytes(path, expected_sha256=expected_sha256,
                                                       max_bytes=max_bytes - total_bytes)
            total_bytes += len(data)
            file_count += 1
            return {'path': guest, 'content': data.decode('utf-8'), 'sha256': digest, 'purpose': purpose}

        items = []
        for item in self.batch.items:
            workspace = self.workspaces[item['item_index']]
            files, source_ranges = [], []
            instance = runtime.load_document(workspace.instance_dir / 'instance.yaml', 'instance')
            for reference in instance['agent_files']:
                path = runtime.project_paths.resolve_logical_path(reference['path'], repo_root=runtime.REPO_ROOT)
                relative = path.relative_to(workspace.instance_dir / 'agent-files')
                files.append(public_file(path, '/task/' + relative.as_posix(),
                                         'instance_agent_files', reference['sha256']))
            for guest, base, relative, access, purpose in runtime._agent_access_rows(workspace, instance):
                if base != 'data':
                    continue
                source_ranges.append(dict(path=guest, access=access, purpose=purpose))
                if not include_source_contents:
                    continue
                path = runtime.project_paths.resolve_logical_path(relative, repo_root=runtime.REPO_ROOT)
                path = checked_path(runtime.REPO_ROOT, path.relative_to(runtime.REPO_ROOT).as_posix(),
                                    regular=False)
                directory = path.is_dir()
                source_files = []
                traversal = closing(file_io.iter_tree_paths(path)) if directory else nullcontext([path])
                with traversal as sources:
                    for source in sources:
                        if source.is_symlink():
                            raise GymError('external text export does not follow source symlinks')
                        if source.is_dir():
                            continue
                        exported = guest + '/' + source.relative_to(path).as_posix() if directory else guest
                        source_files.append(public_file(source, exported, purpose))
                files.extend(sorted(source_files, key=lambda row: row['path']))
            items.append({**item, 'files': files, 'candidate_contract': instance['candidate_contract'],
                          'source_ranges': source_ranges,
                          **runtime.score_policy.fields(instance)})
        public_batch = copy.deepcopy(self.batch.document)
        public_batch.pop('eda_config', None)
        return {'schema_version': 1, 'request_id': self.request_id, 'batch': public_batch,
                'items': items, 'max_rounds': self.max_rounds, 'candidates_per_round': self.candidates_per_round}

    def evaluate(self, **completion) -> dict[str, Any]:
        """Direct convenience call: capture/seal, then evaluate the candidate."""
        return self.evaluate_candidate(self.submit_candidate(**completion))

    def evaluation_scope(self, item_index: int, stages) -> list[str]:
        """Read-only stage request expansion; no sealing, calls or quota charges."""
        if self.state.closed or type(item_index) is not int or item_index not in self.workspaces:
            raise GymError('requires an open session and an admitted Workspace')
        from veriloggym._runtime import evaluation_plan, instance_definition, project_paths
        workspace = self.workspaces[item_index]
        instance = runtime.load_document(workspace.instance_dir / 'instance.yaml', 'instance')
        plan = evaluation_plan.compile_plan(instance, 'stage-preview', self.batch.eda_scope,
            repo_root=runtime.REPO_ROOT, configurations=self._configurations.get(workspace.instance_id))
        reference = plan['source_plan']
        source = instance_definition.load_plan(
            project_paths.resolve_logical_path(reference['path'], repo_root=runtime.REPO_ROOT),
            root=runtime.REPO_ROOT, expected_sha256=reference['sha256'])
        return evaluation_plan.canonical_scope(evaluation_plan.required_scope(plan, stages), source)

    def submit_candidate(self, *, submission_id: str, item_index: int, round_index: int,
                 generation_index: int, group_id: str, files: Mapping[str, str],
                 prompt: Any, response: str, model_started_at: str | None, model_finished_at: str | None,
                 model_elapsed_seconds: float | None, sample_id: str, generation_id: str,
                 parent_submission_id: str | None = None) -> dict[str, Any]:
        """Capture a complete candidate and seal it, without starting EDA.

        The returned identity can be evaluated after reconnect without uploading
        the candidate again. Invalid candidates are still sealed, as in evaluate.
        """
        progress = {'admitted': False, 'phase': 'completion-admission', 'evaluation_status': 'not-started'}
        with self._completion_call(progress, submission_id, item_index, round_index, group_id):
            return self._capture_candidate(submission_id=submission_id, item_index=item_index, round_index=round_index,
                generation_index=generation_index, group_id=group_id, files=files, prompt=prompt, response=response,
                model_started_at=model_started_at, model_finished_at=model_finished_at,
                model_elapsed_seconds=model_elapsed_seconds, sample_id=sample_id, generation_id=generation_id,
                parent_submission_id=parent_submission_id, _progress=progress)

    @contextmanager
    def _completion_call(self, progress, submission_id, item_index, round_index, group_id):
        try:
            yield
        except Exception as exc:
            # Caller errors before admission do not become model failures.
            # After admission keep the reservation/result intact for reconnect.
            if not progress['admitted']:
                raise
            receipt = self.journal.observe_fault(exc, phase=progress['phase'], item_index=item_index,
                round_index=round_index, submission_id=submission_id, group_id=progress.get('group_id', group_id),
                call_id=progress.get('call_id'),
                work_id=self.workspaces[item_index].work_id, record_id=progress.get('record_id'),
                payload_sha256=progress['payload_sha256'], evaluation_status=progress['evaluation_status'])
            with self.lock:
                if progress['phase'] == 'completion-reservation':
                    self._reservation_uncertain.add(submission_id)
            raise GymError(safe_error(exc, progress['phase']), request_id=self.request_id,
                           request_fault=receipt) from exc
        finally:
            if progress.get('owns_record'):
                with self.lock:
                    self.records.pop(submission_id, None)

    def _capture_candidate(self, *, submission_id, item_index, round_index, generation_index, group_id, files,
                  prompt, response, model_started_at, model_finished_at, model_elapsed_seconds,
                  sample_id, generation_id, parent_submission_id, _progress):
        runtime.require_safe_id('submission ID', submission_id)
        if self.state.closed:
            raise GymError('external session is closed')
        if self.journal.document['status'] == 'closed':
            raise GymError('external candidate context is closed')
        runtime.require_safe_id('external group ID', group_id)
        if (type(item_index) is not int or item_index not in self.workspaces
                or type(round_index) is not int or round_index < 0
                or type(generation_index) is not int or generation_index < 1):
            raise GymError('external completion is outside the admitted batch/round/group')
        if not isinstance(files, Mapping) or not isinstance(response, str):
            raise GymError('external completion requires candidate files and response text')
        # Check cheap lengths before JSON encoding can duplicate a huge answer.
        if len(response) > 2 * 1024 * 1024 or sum(len(value) for value in files.values() if isinstance(value, str)) > 2 * 1024 * 1024:
            raise GymError('external completion exceeds 2 MiB')
        files = dict(files)  # Hash, validate and capture the same accepted file mapping.
        payload = {'files': files, 'prompt': prompt, 'response': response, 'parent': parent_submission_id,
                   'item': item_index, 'round': round_index, 'group': group_id, 'index': generation_index,
                   'sample_id': sample_id, 'generation_id': generation_id,
                   'started': model_started_at, 'finished': model_finished_at, 'elapsed': model_elapsed_seconds}
        encoded = bytearray()
        for chunk in json.JSONEncoder(sort_keys=True, ensure_ascii=False, allow_nan=False).iterencode(payload):
            if len(chunk) > 2 * 1024 * 1024 - len(encoded):
                raise GymError('external completion exceeds 2 MiB')
            encoded.extend(chunk.encode())
            if len(encoded) > 2 * 1024 * 1024:
                raise GymError('external completion exceeds 2 MiB')
        digest = hashlib.sha256(encoded).hexdigest()
        for name, content in files.items():
            runtime.require_relative_path('candidate filename', name)
            if not isinstance(content, str):
                raise GymError('external candidate contents must be UTF-8 text')
            if any(str(parent) in files for parent in Path(name).parents if str(parent) != '.'):
                raise GymError('candidate filenames collide with a parent directory')
        workspace, parent, cached = self._reserve_completion(
            submission_id, item_index, round_index, generation_index, parent_submission_id, digest, _progress,
            group_id=group_id)
        if cached is not None:
            return self._candidate_handle(submission_id, digest)
        # Trusted preparation of sibling Records remains parallel. The editor
        # lease covers candidate writes/seal/receipt, not source preparation.
        with self.gym._storage_writer(workspace.records_dir / submission_id,
                admit=not (workspace.records_dir / submission_id).exists()):
            record = self._prepare_completion_record(workspace, submission_id, group_id, generation_index,
                                                     parent, _progress)
            control = self.controls[item_index]
            with control.edit(submission_id):
                _progress['phase'] = 'candidate-seal'
                candidate_hash, resource_failure = self._capture_files_and_seal(record, files)
                context = ModelContext(self.batch.batch_id, self.batch.document['batch_index'], item_index,
                    round_index, workspace.instance_id, workspace.definition_sha256, workspace.work_id,
                    record.record_id, parent['record_id'] if parent else None, self.request_id)
                self._save_model_completion(record, context, payload, digest, candidate_hash, resource_failure)
            if parent and parent.get('round'):
                self.gym._write_previous_feedback(record, parent['round'])
        self.journal.attach(item_index, workspace.work_id, record.record_id)
        return self._candidate_handle(submission_id, digest)

    def _candidate_handle(self, submission_id, digest):
        return dict(request_id=self.request_id, submission_id=submission_id, payload_sha256=digest)

    def _candidate_admission(self, handle):
        if self.state.closed:
            raise GymError('external session is closed')
        if not isinstance(handle, Mapping) or set(handle) != {'request_id', 'submission_id', 'payload_sha256'}:
            raise GymError('invalid candidate handle')
        submission_id = handle['submission_id']
        runtime.require_safe_id('submission ID', submission_id)
        admission = self.reservations.get(submission_id)
        if admission is None or dict(handle) != self._candidate_handle(submission_id, admission['payload_sha256']):
            raise GymError('candidate handle differs from its admitted submission')
        return submission_id, admission

    def evaluate_candidate(self, handle: Mapping[str, str], *, call_id=DEFAULT_CALL, eda_scope=None) -> dict[str, Any]:
        """Run/reconnect one sealed candidate call, without choosing a winner.

        CodeV group collection uses default calls. Selected-branch sessions
        can choose a named full-Scope result; subsets remain intermediate.
        """
        call = self.begin_evaluation(handle, call_id=call_id, eda_scope=eda_scope)
        try:
            return call.result()
        finally:
            call.close()

    def begin_evaluation(self, handle: Mapping[str, str], *, call_id=DEFAULT_CALL, eda_scope=None):
        """Start/reconnect the same evaluator without waiting for its Scope."""
        runtime.require_safe_id('EDA call ID', call_id)
        scope = list(normalize_eda_scope(self.batch.eda_scope if eda_scope is None else eda_scope))
        if not set(scope) <= set(self.batch.eda_scope):
            raise GymError('EDA call exceeds the admitted batch Scope')
        if call_id == DEFAULT_CALL and scope != list(self.batch.eda_scope):
            raise GymError('default completion must use the complete batch Scope')
        with self.lock:
            submission_id, admission = self._candidate_admission(handle)
            item_index, round_index, generation_index = admission['slot']
            if call_id == DEFAULT_CALL and submission_id in self.results:
                result = self.results[submission_id][1]
                self._check_result(result)
                return CompletionCall(value=copy.deepcopy(result))
            if submission_id in self.records:
                raise GymError('submission is already in progress; query the original job')
            call = self.workspaces[item_index].work_dir / 'records' / submission_id / call_path(call_id, 'call.json')
            if self._item_committed(item_index) and not call.exists():
                raise GymError('batch item already finished')
            self.records[submission_id] = (item_index, submission_id)
        progress = dict(admitted=True, owns_record=True, phase='candidate-read', evaluation_status='unknown',
                        record_id=submission_id, payload_sha256=admission['payload_sha256'], call_id=call_id)
        resources = ExitStack()
        resources.enter_context(self._completion_call(progress, submission_id, item_index, round_index, None))
        try:
            record, context = self._sealed_candidate(submission_id, admission)
            progress['group_id'] = record.metadata['generation_group_id']
            evaluation = self._begin_sealed_completion(record, context, progress, call_id=call_id, scope=scope)
            return CompletionCall(resources=resources, evaluation=evaluation,
                commit=lambda summary, publication: self._commit_evaluation(record, context,
                    admission['payload_sha256'], progress, summary, publication, call_id))
        except BaseException:
            import sys
            resources.__exit__(*sys.exc_info())
            raise

    def _sealed_candidate(self, submission_id, admission):
        # Bind metadata here; the Evaluator owns candidate-byte verification.
        item_index, round_index, generation_index = admission['slot']
        workspace = self.workspaces[item_index]
        record = read_record(self.gym.workspaces_root, workspace.work_id, submission_id)
        if record.metadata['state'] != 'sealed':
            raise GymError('candidate must be sealed before inheritance or evaluation')
        model = runtime.load_document(record.record_dir / '.state/model-run.yaml', 'model-run')
        expected_context = dict(request_id=self.request_id, batch_id=self.batch.batch_id,
            batch_index=self.batch.document['batch_index'], item_index=item_index,
            round_index=round_index, adapter_id=self.adapter_id)
        history = model['context'].get('feedback_history')
        if history is not None:
            expected_context['feedback_history'] = history
        if (model['status'] != 'sealed' or model['context'] != expected_context
                or model['work_id'] != workspace.work_id or model['record_id'] != submission_id
                or model['candidate_state_sha256'] != record.metadata['candidate_state_sha256']
                or model.get('external', {}).get('submission_sha256') != admission['payload_sha256']
                or record.metadata['generation_index'] != generation_index
                or record.metadata['generation_group_id'] != admission['group_id']
                or model['external']['group_id'] != record.metadata['generation_group_id']
                or model['external']['parent_submission_id'] != record.metadata['parent_record_id']):
            raise GymError('sealed candidate does not belong to its admitted submission')
        context = ModelContext(self.batch.batch_id, self.batch.document['batch_index'], item_index,
            round_index, workspace.instance_id, workspace.definition_sha256, workspace.work_id,
            submission_id, record.metadata['parent_record_id'], self.request_id,
            feedback_history_sha256=history['sha256'] if history is not None else None)
        return record, context

    def query_evaluation(self, handle: Mapping[str, str], *, call_id=DEFAULT_CALL):
        """Read public intermediate Feedback; never launch or recover a worker."""
        with self.lock:
            submission_id, admission = self._candidate_admission(handle)
        record, context = self._sealed_candidate(submission_id, admission)
        return self.gym.evaluator.query(record, context, call_id)

    def workspace_status(self, item_index):
        """Inspect the durable editor cursor and cumulative admitted usage."""
        with self.lock:
            if type(item_index) is not int or item_index not in self.controls:
                raise GymError('Workspace is outside the admitted batch')
            result = self.controls[item_index].status()
            result['usage']['records'] = max(result['usage']['records'], sum(
                entry['slot'][0] == item_index for entry in self.state.submissions().values()))
            return {**result, 'finished': self._item_committed(item_index)}

    def _item_committed(self, item_index):
        # Journal publication may succeed before its acknowledgement/cache update.
        return self.journal.document['items'][item_index]['status'] in ('completed', 'failed', 'closed')

    def _reserve_completion(self, submission_id, item_index, round_index, generation_index,
                            parent_submission_id, digest, progress, *, group_id):
        """Reserve one candidate identity; no editing or EDA under this lock."""
        with self.lock:
            if submission_id in self._reservation_uncertain:
                raise GymError('reservation publication is uncertain; close and reopen this session before resubmitting',
                               request_id=self.request_id)
            if self._reservation_uncertain and submission_id not in self.reservations:
                raise GymError('candidate admission is uncertain; reopen before admitting another Record',
                               request_id=self.request_id)
            if submission_id in self.results:
                old_digest, result = self.results[submission_id]
                if old_digest != digest:
                    raise GymError('same submission ID has different content')
                progress.update(admitted=True, payload_sha256=digest, phase='completion-read',
                                 evaluation_status='unknown', record_id=result['record_id'])
                self._check_result(result)
                return self.workspaces[item_index], None, copy.deepcopy(result)
            if submission_id in self.records:
                raise GymError('submission is already in progress; query the original job')
            if self._item_committed(item_index):
                old = self.reservations.get(submission_id)
                if (old is None or old['payload_sha256'] != digest
                        or old['slot'] != [item_index, round_index, generation_index] or old['group_id'] != group_id):
                    raise GymError('batch item already finished')
                record, _ = self._sealed_candidate(submission_id, old)
                runtime.verify_candidate(record)
                return self.workspaces[item_index], None, {'record_id': submission_id}
            slot = (item_index, group_id, generation_index)
            if slot in self.slots and submission_id not in self.reservations:
                raise GymError('candidate slot already has an accepted submission')
            parent = None
            if parent_submission_id is not None:
                runtime.require_safe_id('parent submission ID', parent_submission_id)
                entry = self.reservations.get(parent_submission_id)
                if entry is None or entry['slot'][0] != item_index or parent_submission_id == submission_id:
                    raise GymError('parent must be a sealed candidate in this Workspace')
                parent_record, _ = self._sealed_candidate(parent_submission_id, entry)
                runtime.verify_candidate(parent_record)
                parent = dict(record_id=parent_submission_id,
                              round=self.results.get(parent_submission_id, (None, {}))[1].get('round'))
                if parent['round'] is not None:
                    self._check_result(self.results[parent_submission_id][1])
            admission = {'submission_id': submission_id, 'slot': [item_index, round_index, generation_index],
                         'group_id': group_id, 'payload_sha256': digest, 'result': None}
            if submission_id in self.reservations:
                old = self.reservations[submission_id]
                if old['payload_sha256'] != digest or old['slot'] != admission['slot'] or old['group_id'] != group_id:
                    raise GymError('same reserved submission ID has different content')
            # Validate a retry's input identity before treating it as admitted.
            # Completed results/existing Records bypass storage admission.
            if not (self.workspaces[item_index].work_dir / 'records' / submission_id).exists():
                progress.update(admitted=True, payload_sha256=digest, phase='storage-admission')
                self.gym._check_storage_budget()
            if submission_id not in self.reservations:
                progress.update(admitted=True, payload_sha256=digest, phase='workspace-admission')
                count = sum(row['slot'][0] == item_index for row in self.reservations.values())
                with self.controls[item_index].admit('records', used=count):
                    progress['phase'] = 'completion-reservation'
                    self.state.write('completions/' + submission_id + '.json', admission)
                    self.reservations[submission_id] = admission
            progress.update(admitted=True, payload_sha256=digest, phase='completion-reservation')
            workspace = self.workspaces[item_index]
            # Reserve atomically, but never hold the session/result lock while
            # resolving definitions or creating a Record. The Runtime retains
            # its Workspace record-create lock and generation-slot checks.
            self.records[submission_id] = (item_index, None)
            progress['owns_record'] = True
            self.slots.add(slot)
        return workspace, parent, None

    def _prepare_completion_record(self, workspace, submission_id, group_id, generation_index,
                                   parent, progress):
        """Resolve the reserved Record, preserving a resumed candidate unchanged."""
        progress['phase'] = 'record-create'
        prior = None
        if (workspace.work_dir / 'records' / submission_id).exists():
            # A resumed Record may already have a live/final Run. An
            # early candidate read error cannot claim EDA never started.
            progress['evaluation_status'] = 'unknown'
            prior = runtime.resolve_record(workspace.work_id, submission_id, self.gym.workspaces_root)
            if (prior.metadata['generation_group_id'] != group_id or prior.metadata['generation_index'] != generation_index
                    or prior.metadata['parent_record_id'] != (parent['record_id'] if parent else None)):
                raise GymError('reserved completion Record identity differs')
            record_id = submission_id
        else:
            record_id = runtime.initialize_record(workspace.work_id, self.gym.workspaces_root,
                parent_record_id=parent['record_id'] if parent else None,
                requested_trajectory_id=None, new_trajectory=True,
                generation_group_id=group_id, generation_index=generation_index,
                requested_record_id=submission_id, inherit_candidate=bool(parent))
        with self.lock:
            self.records[submission_id] = (self.reservations[submission_id]['slot'][0], record_id)
        progress['record_id'] = record_id
        # Creation checked the definition; retain storage checks here and fresh
        # admission at the sealed EDA boundary, after recording the created ID.
        return prior if prior is not None else read_record(self.gym.workspaces_root, workspace.work_id, record_id)

    def _capture_files_and_seal(self, record, files):
        """Direct submission replaces files; forced seal is independent of validity."""
        limits = self.resource_limits
        resource_failure = budgets.completion_violation(files, limits)
        # The caller owns the Workspace editor through model receipt publication;
        # trusted sibling preparation and EDA remain independent.
        with runtime.file_lock(record.record_lock):
            if record.metadata['state'] == 'sealed':
                candidate_hash = runtime.verify_candidate(record)
            else:
                for child in record.runfiles_dir.iterdir():
                    if child.is_dir() and not child.is_symlink():
                        shutil.rmtree(child)
                    else:
                        child.unlink()
                try:
                    for name, content in (() if resource_failure else files.items()):
                        target = record.runfiles_dir / name
                        target.parent.mkdir(parents=True, exist_ok=True)
                        target.write_text(content, encoding='utf-8')
                finally:
                    candidate_hash = runtime._seal_record_locked(record)
        return candidate_hash, resource_failure

    def _save_model_completion(self, record, context, payload, digest, candidate_hash, resource_failure,
                               agent_edit=None):
        """Persist submitted model metadata without executing or publishing EDA."""
        for name, data in [('prompt.json', json.dumps(payload['prompt'], ensure_ascii=False).encode()),
                           ('response.txt', payload['response'].encode())]:
            path = checked_path(record.record_dir, '.state/' + name, regular=False)
            if path.exists():
                if path.read_bytes() != data:
                    raise GymError('saved model input/output differs from resubmitted completion')
            else:
                runtime.atomic_write_bytes(path, data, mode=0o444)
        model_document = {'schema_version': 1, 'work_id': record.workspace.work_id, 'record_id': record.record_id,
            'context': {'request_id': self.request_id, 'batch_id': self.batch.batch_id,
                        'batch_index': self.batch.document['batch_index'], 'item_index': context.item_index,
                        'round_index': context.round_index, 'adapter_id': self.adapter_id},
            'status': 'sealed', 'started_at': payload['started'], 'finished_at': payload['finished'],
            'elapsed_seconds': payload['elapsed'], 'exit_code': None, 'timed_out': False,
            'end_reason': 'resource-limit' if resource_failure else 'completed', 'candidate_state_sha256': candidate_hash,
            'resource_limits': self.resource_limits, 'resource_failure': resource_failure,
            'external': {'source': 'trainer-completion', 'model': self.model_identity, 'sample_id': payload['sample_id'],
                'timing_source': 'unavailable' if payload['started'] is None else 'trainer',
                'group_id': payload['group'], 'generation_id': payload['generation_id'], 'submission_sha256': digest,
                'parent_submission_id': payload['parent'],
                'prompt': {'path': '.state/prompt.json', 'sha256': runtime.sha256_file(record.record_dir / '.state/prompt.json')},
                'response': {'path': '.state/response.txt', 'sha256': runtime.sha256_file(record.record_dir / '.state/response.txt')}}}
        if agent_edit is not None:
            model_document.update(agent_edit=agent_edit, end_reason=agent_edit['end_reason'],
                                  timed_out=agent_edit['end_reason'] == 'timed-out')
            model_document['external'].update(source='agent-actions', timing_source='runtime')
        if context.feedback_history_sha256 is not None:
            model_document['context']['feedback_history'] = dict(path=feedback_history.INDEX_PATH,
                sha256=context.feedback_history_sha256)
        model_path = checked_path(record.record_dir, '.state/model-run.yaml', regular=False)
        if model_path.exists():
            if runtime.load_document(model_path, 'model-run') != model_document:
                raise GymError('saved model identity differs from resubmitted completion')
        else:
            runtime.atomic_write_yaml(model_path, model_document, 'model-run')

    def _begin_sealed_completion(self, record, context, progress, *, call_id=DEFAULT_CALL, scope=None):
        """The one shared evaluator for direct and formally sealed Agent rounds."""
        workspace = record.workspace
        scope = self.batch.eda_scope if scope is None else scope
        configurations = self._configurations.get(workspace.instance_id)
        if configurations and set(scope) != set(self.batch.eda_scope):
            # The batch freezes choices for all admitted stages; a partial
            # call carries only its choices, without modifying that snapshot.
            configurations = ConfigurationSelection(
                {op: value for op, value in configurations.registered.items() if op in scope},
                {op: value for op, value in configurations.custom.items() if op in scope})
        return self.gym.evaluator.begin(
            record, context, registry=self.gym.registry, journal=self.journal, scope=scope,
            configurations=configurations,
            include_candidate_diff=self.include_diff, publish=True,
            feedback_composition=self.feedback_compositions.get(workspace.instance_id),
            operation_limiter=self.operation_limiter, progress=progress, call_id=call_id,
        )

    def _commit_evaluation(self, record, context, digest, progress, summary, publication, call_id):
        submission_id = record.record_id
        result = self._completion_result(record, context, summary, publication, call_id)
        if call_id != DEFAULT_CALL:
            return result  # Intermediate calls never silently replace the trainer's default result.
        with self.lock:
            progress['phase'] = 'completion-persistence'
            saved = {**self.reservations[submission_id], 'result': result, 'result_sha256': runtime.sha256_bytes(encode(result))}
            self.state.write('completions/' + submission_id + '.json', saved)
            self.reservations[submission_id] = saved
            self.results[submission_id] = (digest, result)
        return copy.deepcopy(result)

    def _completion_result(self, record, context, summary, publication, call_id):
        workspace, submission_id = record.workspace, record.record_id
        handle = {'schema_version': 1, 'work_id': workspace.work_id, 'terminal_record_id': record.record_id,
                  'instance_id': workspace.instance_id, 'definition_sha256': workspace.definition_sha256}
        result = {'schema_version': 1, 'request_id': self.request_id, 'submission_id': submission_id,
            'call_id': call_id,
            'item_index': context.item_index, 'round_index': context.round_index, 'record_id': record.record_id,
            'group_id': record.metadata['generation_group_id'],
            'generation_index': record.metadata['generation_index'], 'parent_submission_id': record.metadata['parent_record_id'],
            'score': summary['score'], 'text': summary['text'], 'failure_kind': summary['failure_kind'],
            'eda_run_id': summary['eda_run_id'], 'trajectory': handle, 'feedback_id': publication['feedback_id'],
            'round': summary, **runtime.score_policy.fields(workspace.metadata)}
        for key in ('failure_policy', 'request_failure'):
            if key in summary:
                result[key] = summary[key]
        return result

    def _completed_result(self, record, context, call_id=DEFAULT_CALL):
        """Read an explicit terminal call; final selection never dispatches EDA."""
        state = self.gym.evaluator.query(record, context, call_id, include_summary=True, registry=self.gym.registry)
        if state['status'] != 'completed' or 'summary' not in state:
            raise GymError('selected evaluation is not publicly complete; resume the original call')
        if state['scope'] != list(self.batch.eda_scope):
            raise GymError('final selection must cover the complete admitted batch Scope')
        return self._completion_result(record, context, state['summary'], state['publication'], call_id)

    def begin_edit(self, **options):
        """Open/resume one incremental draft; its finish uses the same Evaluator."""
        from .agent_session import AgentEditRound
        with self.lock:
            if not hasattr(self, '_edits'):
                self._edits = {}
            submission_id = options.get('submission_id')
            existing = self._edits.get(submission_id)
            if existing is not None:
                existing.check_options(options)
                return existing
            edit = AgentEditRound.open(self, **options)
            self._edits[submission_id] = edit
            return edit

    def _finish_request(self) -> None:
        # The item may already be finalized when the batch commit fails. Retry
        # the durable commit before returning a cached result to the trainer.
        if len(self.finished) == len(self.batch.items):
            self.journal.finish({'schema_version': 1, **{key: self.batch.document[key] for key in
                ('batch_id', 'dataset', 'dataset_usage', 'split', 'batch_index', 'eda_scope')},
                'status': 'completed', 'items': [self.finished[i] for i in range(len(self.batch.items))],
                'feedback_options': {'include_candidate_diff': self.include_diff}, 'created_at': runtime.utc_now()})

    def _finish_result(self, item_index: int, result: dict[str, Any]) -> dict[str, Any]:
        self.journal.finish_item(item_index, result)
        self.finished[item_index] = result
        self._finish_request()
        return copy.deepcopy(result)

    def finish_item(self, item_index: int, terminal_submission_id: str, *, call_id=DEFAULT_CALL) -> dict[str, Any]:
        """Select a completed full-Scope call, not the newest or highest score."""
        with self.lock:
            runtime.require_safe_id('selected EDA call ID', call_id)
            if self.state.closed:
                raise GymError('external session is closed')
            if self.completion_mode != 'selected-branch':
                raise GymError('independent candidate contexts do not select a terminal winner')
            if item_index in self.finished:
                result = self.finished[item_index]
                if result['selection'] != dict(record_id=terminal_submission_id, call_id=call_id):
                    raise GymError('item was already finalized with another terminal submission')
                self._finish_request()
                return copy.deepcopy(result)
            records = self._check_item_idle(item_index)
            return self._finish_result(item_index, self._selected_result(item_index, terminal_submission_id, call_id, records=records))

    def _item_records(self, item_index):
        if type(item_index) is not int or item_index not in self.workspaces:
            raise GymError('Workspace is outside the admitted batch')
        result = {}
        for key, admission in self.reservations.items():
            if admission['slot'][0] == item_index:
                record, context = self._sealed_candidate(key, admission)
                runtime.verify_candidate(record)
                result[key] = (record, context)
        return result

    def _check_item_idle(self, item_index):
        """Do not close a Workspace with managed writers or unresolved EDA."""
        if self._reservation_uncertain or any(row[0] == item_index for row in self.records.values()):
            raise GymError('Workspace has active or uncertain submissions; settle them before final selection')
        records = self._item_records(item_index)
        for record, context in records.values():
            for path in (record.record_dir / 'executions/.state').glob('*/call.json'):
                state = self.gym.evaluator.query(record, context, path.parent.name)
                if state['status'] != 'completed':
                    raise GymError('Workspace has an unfinished evaluation; resume it before final selection')
        return records

    def _selected_result(self, item_index, terminal_submission_id, call_id=DEFAULT_CALL, *, records=None):
        records = self._item_records(item_index) if records is None else records
        if terminal_submission_id not in records:
            raise GymError('terminal selection does not belong to this Workspace')
        terminal = self._completed_result(*records[terminal_submission_id], call_id)
        chain, seen, current = [], set(), terminal_submission_id
        while current is not None:
            if current in seen or current not in records:
                raise GymError('invalid selected candidate ancestry')
            seen.add(current)
            record, _ = records[current]
            parent_id = record.metadata['parent_record_id']
            if (parent_id is None and record.metadata['step_index'] != 0) or (parent_id is not None and (
                    parent_id not in records or records[parent_id][0].metadata['step_index'] != record.metadata['step_index'] - 1)):
                raise GymError('selected candidate ancestry has inconsistent steps')
            if current == terminal_submission_id:
                chain.append(terminal['round'])
            elif (record.record_dir / call_path(DEFAULT_CALL, 'call.json')).exists():
                chain.append(self._completed_result(*records[current])['round'])
            # An unmeasured ancestor remains in trajectory, without invented Feedback.
            current = parent_id
        workspace = self.workspaces[item_index]
        return {**self.batch.items[item_index], 'work_id': workspace.work_id,
            'score': terminal['score'], 'text': terminal['text'], 'rounds': list(reversed(chain)), 'error': None,
            'selection': dict(record_id=terminal_submission_id, call_id=call_id),
            'candidate_trajectories': [dict(schema_version=1, work_id=workspace.work_id,
                terminal_record_id=record.record_id, instance_id=workspace.instance_id,
                definition_sha256=workspace.definition_sha256) for record, _ in sorted(records.values(),
                    key=lambda row: (row[0].metadata['step_index'], row[0].metadata['created_at'], row[0].record_id))],
            **runtime.score_policy.fields(workspace.metadata)}

    def finish_context(self) -> dict[str, Any]:
        """Close an idle context without a model-round grid or aggregate reward.

        Candidate/call results are already independently committed. The caller
        decides whether it has all its inputs; no missing sample is fabricated.
        """
        with self.lock:
            if self.state.closed or self.completion_mode != 'independent':
                raise GymError('requires an open independent candidate context')
            if self.journal.document['status'] != 'closed':
                for item_index in self.workspaces:
                    self._check_item_idle(item_index)
            # A failed publication must retry the same closed document, not
            # mistake its in-memory mutation for a durable acknowledgement.
            self.journal.close_context()
            return {'request_id': self.request_id, 'status': 'closed'}
