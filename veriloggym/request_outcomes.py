"""Qualified terminal results for a candidate call, before its EDA Run exists.

This is not a second scheduler. The synchronous dispatch call must have raised,
and the Record lock must prove no Run/partial reservation/Execution for this call exists.
Only default executable dispatch is covered. Ordinary calls save a small
identity binding; environment probes and reference lookup run on failure only.
"""
from pathlib import Path

from veriloggym._runtime import evaluation_outcomes, request_faults, score_policy, validate_protocol_schema as PROTOCOL
from veriloggym._runtime.file_io import sha256_file
from veriloggym._runtime.record_store import checked_path as _path, require_identity as _identity, verify_candidate, read_events, utc_now
from .contracts import OPERATION_ORDER

DEFAULT_CALL = 'default'


def call_path(call_id, name):
    from .contracts import require_safe_id
    require_safe_id('EDA call ID', call_id)
    return f'executions/.state/{call_id}/{name}'


ADMISSION = call_path(DEFAULT_CALL, 'request-admission.json')
RESULT = call_path(DEFAULT_CALL, 'request-result.json')


def _read(record, name, *, expected_sha256=None, call_id=DEFAULT_CALL):
    # Admission is bounded control metadata. Result text may hold the explicitly
    # requested full candidate diff, as before; do not silently truncate it.
    return PROTOCOL.read_document(_path(record.record_dir, call_path(call_id, Path(name).name)),
        "request-result" if name == RESULT else None, expected_sha256=expected_sha256,
        max_bytes=1024 * 1024 if name == ADMISSION else None)


def _identity_for(record, call_id=DEFAULT_CALL):
    model_path = _path(record.record_dir, '.state/model-run.yaml')
    model, digest = PROTOCOL.read_document(model_path, 'model-run')
    _identity(model, {key: record.metadata[key] for key in ('work_id', 'record_id', 'candidate_state_sha256')})
    _identity(model, {'status': 'sealed'})
    return {**{key: record.metadata[key] for key in
        ('work_id', 'record_id', 'instance_id', 'definition_sha256', 'candidate_state_sha256')},
        'request_id': model['context']['request_id'], 'model_sha256': digest, 'call_id': call_id}


def reference(record, call_id=DEFAULT_CALL):
    return load(record, call_id=call_id)[1]


def load(record, expected=None, *, call_id=DEFAULT_CALL):
    """Read immutable result facts without current Registry/EDA access."""
    call_id = expected['call_id'] if expected is not None else call_id
    document, digest = _read(record, RESULT, call_id=call_id)
    _identity(document['identity'], _identity_for(record, call_id))
    admission, _ = _read(record, ADMISSION, expected_sha256=document['admission_sha256'], call_id=call_id)
    _identity(admission['identity'], document['identity'])
    if (admission['binding'] != document['binding'] or document['environments'] != admission['binding']['environments']):
        raise ValueError('request outcome environment/configuration binding mismatch')
    observed = {**{key: document['identity'][key] for key in
        ('request_id', 'work_id', 'record_id', 'candidate_state_sha256', 'call_id')}, 'sha256': digest}
    if expected is not None and observed != expected:
        raise ValueError('request outcome reference mismatch')
    return document, observed


def feedback(record, expected=None, *, call_id=DEFAULT_CALL):
    document, ref = load(record, expected, call_id=call_id)
    result = {**document['identity'], 'schema_version': 1, 'eda_run_id': None,
        'eda_scope': document['binding']['eda_scope'], 'score': 0,
        'text': document['text'], 'failure_kind': 'infrastructure_error',
        'created_at': document['created_at'], 'operation_feedback': [],
        'request_failure': ref, **score_policy.fields(record.workspace.metadata)}
    result['failure_policy'] = evaluation_outcomes.failure_policy(result,
        {'admission_sha256': document['admission_sha256'], 'request_failure': ref},
        document['qualification'], 'Synchronous call failed before its EDA Run/dispatch. '
        'Current configuration, adapters and independently verified environments match one passing reference; '
        'no EDA execution or measured value is claimed.')
    return result


def resume(record, request_id, scope, include_diff, *, call_id=DEFAULT_CALL):
    """Read the original terminal request, irrespective of later host changes."""
    from veriloggym._runtime import evaluation_plan
    verify_candidate(record)
    document, ref = load(record, call_id=call_id)
    _identity(document['identity'], {'request_id': request_id})
    operations = evaluation_plan.canonical_scope(None if scope is None else scope.split(','), {'plan_id': 'saved-request',
        'default_scope': document['binding']['eda_scope'], 'supported_scopes': [document['binding']['eda_scope']]})
    if (operations != document['binding']['eda_scope']
            or include_diff != _read(record, ADMISSION, call_id=call_id)[0]['include_candidate_diff']):
        raise ValueError('cannot reinterpret a saved request result with different options')
    return {'eda_run_id': None, 'feedback_path': call_path(call_id, 'request-result.json'), 'request_failure': ref}


def _quiet(record, call_id=DEFAULT_CALL):
    """Call with record_lock: request_eda_run uses this same exclusion."""
    root = _path(record.record_dir, 'executions', regular=False)
    if not root.is_dir():
        raise ValueError('missing execution control directory')
    # Other calls in this Record do not belong to this failed dispatch. The
    # requested Run ID is fixed before dispatch, so never infer from "latest".
    if any(row['eda_run_id'] == call_id for row in read_events(_path(root, 'runs.tsv', regular=False))):
        raise ValueError('EDA Run already exists; request failure cannot close it')
    partial = [f'plans/{call_id}.yaml', f'plans/{call_id}', f'keep-policies/{call_id}.yaml',
               *[f'.state/{call_id}/{name}' for name in
                 ('owner-request.json', 'dispatch.json', 'owner.json', 'owner-launch.json', 'owner-result.json')]]
    if any(_path(root, name, regular=False).exists() for name in partial):
        raise ValueError('partial or active EDA state requires recovery, not a request zero')
    for operation in OPERATION_ORDER:
        operation_dir = _path(root, operation, regular=False)
        for directory in operation_dir.iterdir() if operation_dir.exists() else ():
            execution, _ = PROTOCOL.read_document(_path(directory, 'execution.yaml'), 'execution')
            if execution['eda_run_id'] == call_id:
                raise ValueError('Execution already exists for this call')


def _planned(deployment_path, record, scope, worker, aggregator):
    from veriloggym._runtime import protocol_runtime as runtime, evaluation_plan
    from veriloggym._runtime import environment_runtime as environment, dependency_overrides
    from .qualifications import reference_binding
    instance = runtime.load_document(record.workspace.instance_dir / "instance.yaml", "instance")
    resolved = evaluation_plan.compile_plan(
        instance, "request-admission", None if scope is None else scope.split(","),
        repo_root=runtime.REPO_ROOT,
    )
    dispatch = {'worker': {'sha256': sha256_file(worker.command), 'timeout_seconds': worker.timeout_seconds},
        'aggregator': {'sha256': sha256_file(aggregator.command), 'timeout_seconds': aggregator.timeout_seconds}}
    default = {'worker': {'sha256': sha256_file(Path(runtime.__file__).parent / 'operation_worker.py'), 'timeout_seconds': None},
        'aggregator': {'sha256': resolved['scope_aggregator']['sha256'], 'timeout_seconds': None}}
    if dispatch != default:
        raise ValueError('request zero covers only default executable adapters/watchdogs')
    configurations, environments = [], []
    for node in resolved['nodes']:
        config = runtime._resolved_configuration(record, node['configuration'])
        dependency_overrides.verify_configuration(resolved, node['operation'], config)
        configurations.append(config)
        environments.append(environment.environment_identity(node['operation'], {
            'provider': config['provider'], 'tool_environment': config['provider']['tool_environment'],
            'prepared_environment': config['provider']['prepared_environment']}))
    binding = reference_binding(resolved, environments, dispatch=dispatch, default_dispatch=default)
    return {'schema_version': 1, 'identity': _identity_for(record), 'binding': binding,
            'deployment_sha256': sha256_file(deployment_path)}, configurations


class Attempt:
    def __init__(self, record, journal, scope, worker, aggregator, *, registry, deployment_path, include_diff=False,
                 call_id=DEFAULT_CALL):
        self.record, self.journal = record, journal
        self.registry, self.deployment_path = registry, deployment_path
        self.scope, self.worker, self.aggregator = scope, worker, aggregator
        self.include_diff = include_diff
        self.call_id = call_id
        self.admission_path = call_path(call_id, 'request-admission.json')
        self.result_path = call_path(call_id, 'request-result.json')
        self.identity = _identity_for(record, call_id)
        if self.identity['request_id'] != journal.request_id:
            raise ValueError('candidate belongs to another request')
        model, _ = PROTOCOL.read_document(record.record_dir / '.state/model-run.yaml', 'model-run')
        self.item_index, self.round_index = model['context']['item_index'], model['context']['round_index']
        item = journal.document['items'][self.item_index]
        _identity(item, {k: self.identity[k] for k in ('instance_id', 'definition_sha256')})

    def _plan(self):
        admission, configurations = _planned(self.deployment_path, self.record, self.scope, self.worker, self.aggregator)
        admission['identity']['call_id'] = self.call_id
        admission['include_candidate_diff'] = self.include_diff
        return admission, configurations

    def prepare(self):
        from veriloggym._runtime import protocol_runtime as runtime
        with runtime.file_lock(self.record.record_lock):
            verify_candidate(self.record)
            if _path(self.record.record_dir, self.result_path, regular=False).exists():
                self.record = runtime.resolve_record(self.record.workspace.work_id, self.record.record_id,
                                                     self.record.workspace.workspaces_root)
                return resume(self.record, self.journal.request_id, self.scope, self.include_diff, call_id=self.call_id)
            _quiet(self.record, self.call_id)
            self.admission, _ = self._plan()
            path = _path(self.record.record_dir, self.admission_path, regular=False)
            if path.exists():
                if _read(self.record, ADMISSION, call_id=self.call_id)[0] != self.admission:
                    raise ValueError('request configuration changed after candidate admission')
            else:
                request_faults._write_once(path, self.admission)
        return None

    def outcome(self):
        return {'eda_run_id': None, 'feedback_path': self.result_path,
                'request_failure': reference(self.record, self.call_id)}

    def complete_failure(self, exc):
        """Only invoked after the synchronous dispatch call raised."""
        from veriloggym._runtime import protocol_runtime as runtime, environment_runtime as environment
        from .dataset_registry import _resolve_definition_file
        try:
            with runtime.file_lock(self.record.record_lock, blocking=False):
                # Failed dispatch may never have reached request_eda_run's
                # locked definition check. A stale Instance is not authorized
                # to consume a qualified zero from a cached Registry entry.
                self.record = runtime.resolve_record(self.record.workspace.work_id, self.record.record_id,
                                                     self.record.workspace.workspaces_root)
                verify_candidate(self.record)
                _quiet(self.record, self.call_id)
                current, configurations = self._plan()
                if current != self.admission or _read(self.record, ADMISSION, call_id=self.call_id)[0] != self.admission:
                    raise ValueError('request binding changed before its failure')
                environments = []
                for config in configurations:
                    resources = environment.resolve_resources(self.record,
                        self.record.record_dir / '.state', config, self.deployment_path)
                    environments.append(environment.environment_identity(config['operation'], {
                        'provider': config['provider'], 'tool_environment': resources.tool,
                        'prepared_environment': resources.prepared}))
                if environments != self.admission['binding']['environments']:
                    raise ValueError('current environments differ from admitted configuration')
                # Probe completion does not waive a concurrent deployment/config change.
                if self._plan()[0] != self.admission:
                    raise ValueError('configuration changed during environment verification')
                entry = self.registry.instances[self.record.workspace.instance_id]
                if entry.definition_sha256 != self.identity['definition_sha256']:
                    raise ValueError('current definition differs from admitted candidate')
                proof = self.registry.reference_qualification(entry, self.admission['binding'])
                if proof is None:
                    raise ValueError('no matching current reference Qualification')
                proof_path = _resolve_definition_file(self.registry.root, proof['path'], 'Reference Qualification')
                if sha256_file(proof_path) != proof['sha256']:
                    raise ValueError('reference Qualification changed after lookup')
                fault = self.journal.observe_fault(exc, phase='request-pre-dispatch', item_index=self.item_index,
                    work_id=self.identity['work_id'], record_id=self.identity['record_id'], round_index=self.round_index,
                    call_id=self.call_id, evaluation_status='not-started')
                if not fault['persisted']:
                    raise ValueError('request fault could not be durably saved')
                text = request_faults.safe_error(exc, 'request-pre-dispatch')
                text += ' No EDA Run was created or dispatched for this call; tool measurements are unavailable.'
                _, diff = runtime.candidate_diff_feedback(self.record, self.include_diff)
                if self.include_diff:
                    text += '\n\n[candidate-diff]\n' + diff
                document = {'schema_version': 1, 'identity': self.identity,
                    'admission_sha256': sha256_file(self.record.record_dir / self.admission_path),
                    'binding': self.admission['binding'], 'environments': environments, 'qualification': proof,
                    'fault': fault, 'status': 'completed', 'not_dispatched': True, 'score': 0,
                    'failure_kind': 'infrastructure_error', 'text': text, 'created_at': utc_now()}
                PROTOCOL.validate_document('request-result', document)
                request_faults._write_once(_path(self.record.record_dir, self.result_path, regular=False), document)
                return self.outcome()
        except Exception as proof_error:
            try:
                self.journal.observe_fault(proof_error, phase='request-zero-verification', item_index=self.item_index,
                    work_id=self.identity['work_id'], record_id=self.identity['record_id'], round_index=self.round_index,
                    call_id=self.call_id)
            except Exception:
                # The caller still handles the original dispatch error. A
                # broken diagnostic sink cannot grant zero or replace its cause.
                pass
            return None
