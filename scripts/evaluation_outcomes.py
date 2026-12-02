"""Training consumption of trusted terminal Feedback, not Task scoring.

This module deliberately uses only the standard library: trainer containers do
not need Gym, its Registry, or its hidden assets. The host Runtime resolves the
Qualification proof. Callers MUST bind the response to the submitted request
and receive it through their trusted bridge; this is not response authentication.
Missing replies and running jobs are never converted to completed zero scores.
"""

try:
    from _bootstrap import register_script_module
except ModuleNotFoundError:
    from veriloggym._runtime._bootstrap import register_script_module
register_script_module(__name__, __file__)
import hashlib
import json
import math
import os
import re
import warnings

# These files are copied into standalone trainer bundles without veriloggym.
# Keep this standard-library-only mirror in sync with contracts.OPERATION_ORDER;
# the report-analysis regression checks that authority without expanding mounts.
OPERATION_ORDER = ("rtl-simulation", "synthesis", "implementation", "report-analysis", "formal-verification")


class OutcomeError(ValueError):
    """Feedback cannot be consumed under the established training policy."""


def binding_sha256(binding):
    return hashlib.sha256(json.dumps(binding, sort_keys=True, separators=(',', ':'),
                                    allow_nan=False).encode()).hexdigest()


def strict_qualification_enabled():
    """Return whether unqualified terminal infrastructure zeros must be blocked.

    Warning-only consumption is the default so a terminal, identity-bound
    infrastructure/dependency result remains observable to the trainer while
    retaining its unverified classification.  Strict admission is an explicit
    deployment choice and is deliberately environment-scoped rather than
    inferred from a mutable result document.
    """
    return os.environ.get('VERILOGGYM_STRICT_QUALIFICATION', '').strip().lower() in {
        '1', 'true', 'yes', 'on'
    }


def legacy_schema_compat_enabled():
    """Use the pre-marker failure-policy shape for an older frozen schema."""
    return os.environ.get('VERILOGGYM_LEGACY_SCHEMA_COMPAT', '').strip().lower() in {
        '1', 'true', 'yes', 'on'
    }


def failure_policy(identity, binding, qualification, reason):
    """Freeze a host-resolved decision; never infer a Qualification from score."""
    policy = {
        'rule': 'qualified-failure-zero' if qualification is not None else 'unverified-failure',
        'training_classification': 'model_output_noncompliant' if qualification is not None else None,
        **{key: identity[key] for key in ('instance_id', 'definition_sha256', 'eda_run_id')},
        'terminal_status': 'completed', 'eda_scope': list(identity['eda_scope']),
        'binding_sha256': binding_sha256(binding), 'qualification': qualification,
        'reason': (reason + ' Training policy: every terminal infrastructure/dependency zero in this '
                   'qualified setup is treated as model output noncompliance, without requiring '
                   'proof of candidate causation. The observed failure and diagnostics are retained.'
                   if qualification is not None else reason),
        **({'request_failure': identity['request_failure']} if 'request_failure' in identity else {}),
    }
    # The current schema records these explicit markers. A frozen older bundle
    # can opt into its compatible shape while retaining the same warning-only
    # rule and identity binding.
    if not legacy_schema_compat_enabled():
        policy.update(qualification_pass_issued=qualification is not None,
                      unverified=qualification is None)
    return policy


def consume_feedback(document, *, maximum, expected_identity=None):
    """Return the Task scalar unchanged, or reject an untrusted/unverified result.

    Candidate failures remain ordinary Task results. Infrastructure/dependency
    failures need the host's matching reference Qualification and a terminal
    zero; all such qualified zeros count as model output noncompliance under
    the training policy, irrespective of physical cause. No masking, replacement
    of metrics, retry, or group filtering occurs.
    """
    if not isinstance(document, dict):
        raise OutcomeError('Feedback must be an object')
    for key, value in (expected_identity or {}).items():
        if type(document.get(key)) is not type(value) or document.get(key) != value:
            raise OutcomeError('Feedback identity mismatch: ' + key)
    # These are request/transport observations, not Task outcomes. Check before
    # the ordinary candidate-failure fast path: a bridge must not turn a lost
    # reply into an accepted zero merely by labelling it candidate_failure.
    if (document.get('request_fault') is not None or document.get('bridge_error') is not None
            or document.get('error') is not None or document.get('training_consumable') is False):
        raise OutcomeError('Request/transport fault has no consumable terminal Feedback')
    for field in ('eda_run_status', 'evaluation_status', 'status'):
        if field in document and document[field] != 'completed':
            raise OutcomeError('Feedback is not a confirmed terminal result: ' + field)
    score = document.get('score')
    kind = document.get('failure_kind', 'missing')
    if type(score) not in (int, float) or not math.isfinite(score) or not 0 <= score <= maximum:
        raise OutcomeError('Feedback score is outside the declared range')
    if kind not in (None, 'candidate_failure', 'dependency_failure', 'infrastructure_error'):
        raise OutcomeError('Feedback failure kind is missing or unknown')
    if kind is not None and score != 0:
        raise OutcomeError('Failed Feedback must retain its zero score')
    if 'request_failure' in document and (kind != 'infrastructure_error' or document.get('eda_run_id') is not None):
        raise OutcomeError('Request failure cannot claim an EDA result or a candidate verdict')
    if kind in (None, 'candidate_failure'):
        return float(score)

    policy = document.get('failure_policy')
    if not isinstance(policy, dict) or policy.get('rule') not in {'qualified-failure-zero', 'unverified-failure'}:
        raise OutcomeError('Infrastructure/dependency zero needs a matching reference Qualification')
    allowed_policy_fields = {'training_classification', 'request_failure',
                             'qualification_pass_issued', 'unverified'}
    required_policy_fields = {'rule', 'instance_id', 'definition_sha256', 'eda_run_id', 'terminal_status',
                              'eda_scope', 'binding_sha256', 'qualification', 'reason'}
    if (not required_policy_fields <= set(policy)
            or set(policy) - required_policy_fields - allowed_policy_fields):
        raise OutcomeError('Failure policy receipt is incomplete or has unknown fields')
    if policy.get('rule') == 'unverified-failure':
        if (policy.get('qualification') is not None
                or policy.get('training_classification') is not None
                or policy.get('qualification_pass_issued', False) is not False
                or policy.get('unverified', True) is not True):
            raise OutcomeError('Unverified failure policy marker is inconsistent')
        if 'request_failure' in document or 'request_failure' in policy:
            raise OutcomeError('Request failure requires a matching reference Qualification')
        _validate_terminal_failure_policy(document, policy)
        if strict_qualification_enabled():
            raise OutcomeError('Infrastructure/dependency zero needs a matching reference Qualification')
        warnings.warn(
            'Consuming unverified terminal infrastructure/dependency zero in warning-only mode; '
            + 'binding_sha256=' + str(policy.get('binding_sha256')) + '; reason=' + str(policy.get('reason')),
            RuntimeWarning, stacklevel=2)
        return 0.0
    if policy.get('qualification_pass_issued', True) is not True or policy.get('unverified', False) is not False:
        raise OutcomeError('Qualified failure policy marker is inconsistent')
    # Older immutable receipts remain readable; do not rewrite historical
    # records to add today's explicit classification. New receipts always emit it.
    if policy.get('training_classification', 'model_output_noncompliant') != 'model_output_noncompliant':
        raise OutcomeError('Qualified zero must be classified as model output noncompliance')
    if policy.get('terminal_status') != 'completed':
        raise OutcomeError('Failure is not a confirmed terminal result')
    if document.get('eda_run_status', 'completed') != 'completed':
        raise OutcomeError('EDA Run is not a confirmed terminal result')
    scope = policy['eda_scope']
    if (not isinstance(scope, list) or not scope
            or any(not isinstance(op, str) for op in scope)
            or scope != [op for op in OPERATION_ORDER if op in scope]
            or 'implementation' in scope and 'synthesis' not in scope):
        raise OutcomeError('Failure policy has an invalid EDA Scope')
    if not isinstance(document.get('text'), str) or not document['text'].strip():
        raise OutcomeError('Failure Feedback must explain what failed')
    if not isinstance(policy.get('reason'), str) or not policy['reason'].strip():
        raise OutcomeError('Failure policy must explain its Qualification basis')
    identity = dict(document.get('trajectory') or {}) | document
    for key in ('instance_id', 'definition_sha256'):
        if not isinstance(identity.get(key), str) or policy.get(key) != identity[key]:
            raise OutcomeError('Failure policy identity mismatch: ' + key)
    request_failure = document.get('request_failure')
    if request_failure is not None:
        if (policy.get('request_failure') != request_failure or document.get('eda_run_id') is not None
                or policy.get('eda_run_id') is not None or not isinstance(request_failure, dict)
                or set(request_failure) != {'request_id', 'work_id', 'record_id', 'candidate_state_sha256', 'call_id', 'sha256'}):
            raise OutcomeError('Request failure receipt is missing or mismatched')
        if (not isinstance(request_failure['call_id'], str)
                or not re.fullmatch(r'[A-Za-z0-9][A-Za-z0-9_.-]*', request_failure['call_id'])
                or ('call_id' in identity and identity['call_id'] != request_failure['call_id'])):
            raise OutcomeError('Request failure call identity mismatch')
        for key in ('request_id', 'work_id', 'record_id'):
            value = request_failure[key]
            if not isinstance(value, str) or not re.fullmatch(r'[A-Za-z0-9][A-Za-z0-9_.-]*', value):
                raise OutcomeError('Request failure has invalid identity: ' + key)
            observed = identity.get('terminal_record_id') if key == 'record_id' and key not in identity else identity.get(key)
            if observed is None or observed != value:
                raise OutcomeError('Request failure identity mismatch: ' + key)
        for key in ('sha256', 'candidate_state_sha256'):
            value = request_failure[key]
            if not isinstance(value, str) or not re.fullmatch(r'[0-9a-f]{64}', value):
                raise OutcomeError('Request failure has invalid hash: ' + key)
        if ('candidate_state_sha256' in identity and
                identity['candidate_state_sha256'] != request_failure['candidate_state_sha256']):
            raise OutcomeError('Request failure candidate mismatch')
    elif ('request_failure' in policy or not isinstance(identity.get('eda_run_id'), str)
            or policy.get('eda_run_id') != identity['eda_run_id']):
        raise OutcomeError('Failure policy identity mismatch: eda_run_id')
    proof = policy.get('qualification')
    if (not isinstance(proof, dict) or set(proof) != {'id', 'path', 'sha256'}
            or not all(isinstance(proof[k], str) and proof[k] for k in proof)):
        raise OutcomeError('Reference Qualification receipt is missing')
    for value in (policy.get('binding_sha256'), policy.get('definition_sha256'), proof['sha256']):
        if not isinstance(value, str) or not re.fullmatch(r'[0-9a-f]{64}', value):
            raise OutcomeError('Failure policy has an invalid identity hash')
    return 0.0


def _validate_terminal_failure_policy(document, policy):
    """Validate identity and terminal fields shared by qualified/unverified zeroes."""
    if policy.get('terminal_status') != 'completed':
        raise OutcomeError('Failure is not a confirmed terminal result')
    if document.get('eda_run_status', 'completed') != 'completed':
        raise OutcomeError('EDA Run is not a confirmed terminal result')
    scope = policy.get('eda_scope')
    if (not isinstance(scope, list) or not scope
            or any(not isinstance(op, str) for op in scope)
            or scope != [op for op in OPERATION_ORDER if op in scope]
            or 'implementation' in scope and 'synthesis' not in scope):
        raise OutcomeError('Failure policy has an invalid EDA Scope')
    if not isinstance(document.get('text'), str) or not document['text'].strip():
        raise OutcomeError('Failure Feedback must explain what failed')
    if not isinstance(policy.get('reason'), str) or not policy['reason'].strip():
        raise OutcomeError('Failure policy must explain its Qualification basis')
    identity = dict(document.get('trajectory') or {}) | document
    for key in ('instance_id', 'definition_sha256'):
        if not isinstance(identity.get(key), str) or policy.get(key) != identity[key]:
            raise OutcomeError('Failure policy identity mismatch: ' + key)
    if (not isinstance(identity.get('eda_run_id'), str)
            or policy.get('eda_run_id') != identity['eda_run_id']):
        raise OutcomeError('Failure policy identity mismatch: eda_run_id')
    if 'eda_scope' in document and policy.get('eda_scope') != document['eda_scope']:
        raise OutcomeError('Failure policy identity mismatch: eda_scope')
    for value in (policy.get('binding_sha256'), policy.get('definition_sha256')):
        if not isinstance(value, str) or not re.fullmatch(r'[0-9a-f]{64}', value):
            raise OutcomeError('Failure policy has an invalid identity hash')


def training_classification(document, *, maximum, expected_identity=None):
    """Validated training interpretation, separate from observed failure_kind.

    A zero Task score without a failure is not automatically noncompliance
    (it may be a valid measurement). Unqualified and nonterminal faults cannot
    acquire a model label merely by setting a flag in a response.
    """
    consume_feedback(document, maximum=maximum, expected_identity=expected_identity)
    if document['failure_kind'] is None:
        return None
    policy = document.get('failure_policy')
    if isinstance(policy, dict) and policy.get('rule') == 'unverified-failure':
        return None
    return 'model_output_noncompliant'
