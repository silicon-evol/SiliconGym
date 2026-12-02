"""Small failure observations, not EDA results or training rewards.

Shared by the Runtime and stdlib-only trainer transports. A caught exception
proves that a call failed, NOT that its detached EDA owner stopped. Only the
identity-bound terminal Feedback/Qualification path authorizes a zero; this
module's observations alone never grant that authorization.
"""

try:
    from _bootstrap import register_script_module
except ModuleNotFoundError:
    from veriloggym._runtime._bootstrap import register_script_module
register_script_module(__name__, __file__)
from datetime import datetime, timezone
import hashlib
import json
import os
from pathlib import Path
import tempfile
import traceback
import uuid


def encode(value):
    return (json.dumps(value, sort_keys=True, ensure_ascii=False, allow_nan=False,
                       separators=(',', ':')) + '\n').encode()


def _storage_failure(exc):
    # Only whitelisted numeric guard facts may cross the public boundary.
    # Do not expose an arbitrary exception attribute or raw message.
    value = getattr(exc, 'storage_failure', None)
    if (isinstance(value, dict) and set(value) == {'key', 'maximum', 'observed', 'enforcement'}
            and value['key'] in ('workspace_bytes', 'entries', 'min_free_bytes')
            and value['enforcement'] == 'soft'
            and all(type(value[k]) is int and value[k] >= 0 for k in ('maximum', 'observed'))):
        return dict(value)
    return None


def safe_error(exc, phase):
    """Never include arbitrary exception text (paths, prompts, oracle, secrets)."""
    budget = getattr(exc, 'workspace_budget', None)
    if isinstance(budget, str) and budget in ('records', 'eda_calls', 'actions', 'output_bytes', 'seconds'):
        return f'Workspace {budget} budget exhausted during {phase}.'
    number = exc.errno if isinstance(exc, OSError) and type(exc.errno) is int else None
    detail = type(exc).__name__
    if number is not None:
        detail += f', errno={number} ({os.strerror(number)})'
    failure = _storage_failure(exc)
    if failure is not None:
        detail += (f", workspaces {failure['key']}, limit={failure['maximum']}, "
                   f"observed={failure['observed']} (soft admission guard)")
    return f'Infrastructure error during {phase}: {detail}.'


def _write_once(path, document):
    from veriloggym._runtime import storage_accounting as storage
    root = storage.owning_root(path)
    if root is None:
        return _persist_once(path, document)
    # Fault evidence remains writable when new work is quota-blocked. Its
    # actual residue is nevertheless charged to the same owning unit.
    with storage.path_mutation(root, path):
        return _persist_once(path, document)


def _persist_once(path, document):
    path = Path(path)
    for component in (path, *path.parents):
        if component.is_symlink():
            raise ValueError('symbolic fault metadata path')
    path.parent.mkdir(parents=True, exist_ok=True)
    descriptor, temporary = tempfile.mkstemp(prefix='.fault-', dir=path.parent)
    try:
        with os.fdopen(descriptor, 'wb') as stream:
            stream.write(encode(document))
            stream.flush()
            os.fsync(stream.fileno())
        os.link(temporary, path)  # create-only, never overwrite a prior observation
        descriptor = os.open(path.parent, os.O_RDONLY | os.O_DIRECTORY)
        try:
            os.fsync(descriptor)
        finally:
            os.close(descriptor)
    finally:
        Path(temporary).unlink()


def observe(exc, directory, *, identity, phase, origin='runtime',
            evaluation_status='unknown', private_directory=None):
    """Best effort persistence with an explicit, non-success fallback.

    The returned receipt is attached to the original exception even on ENOSPC.
    Callers must still raise/handle that exception; this function never returns
    Feedback, asserts EDA termination, or grants training consumption.
    """
    if evaluation_status not in ('not-started', 'unknown'):
        raise ValueError('fault observation cannot assert a terminal EDA result')
    fault_id = 'fault-' + uuid.uuid4().hex
    document = {
        'schema_version': 1, 'fault_id': fault_id,
        'created_at': datetime.now(timezone.utc).isoformat().replace('+00:00', 'Z'),
        'origin': origin, 'identity': dict(identity), 'phase': phase,
        'exception_type': type(exc).__name__,
        'errno': exc.errno if isinstance(exc, OSError) and type(exc.errno) is int else None,
        'text': safe_error(exc, phase), 'evaluation_status': evaluation_status,
        'training_consumable': False, 'private_diagnostic_saved': False,
    }
    failure = _storage_failure(exc)
    if failure is not None:
        document['storage_failure'] = failure
    receipt = {'fault_id': fault_id, 'persisted': False, 'sha256': None,
               'evaluation_status': evaluation_status, 'training_consumable': False,
               'persistence_error': None}
    if private_directory is not None:
        try:
            _write_once(Path(private_directory) / (fault_id + '.json'), {
                'fault_id': fault_id, 'identity': dict(identity),
                'exception_type': type(exc).__name__, 'private_error': str(exc)[:16384],
                'private_traceback': ''.join(traceback.format_exception(exc))[-32768:]})
            document['private_diagnostic_saved'] = True
        except Exception as private_error:
            document['private_diagnostic_error'] = safe_error(private_error, 'private-fault-persistence')
    try:
        data = encode(document)
        if len(data) > 64 * 1024:
            raise ValueError('fault observation exceeds size limit')
        _write_once(Path(directory) / (fault_id + '.json'), document)
        receipt.update(persisted=True, sha256=hashlib.sha256(data).hexdigest())
    except Exception as persist_error:
        receipt['persistence_error'] = safe_error(persist_error, 'fault-persistence')
    exc.gym_fault = receipt
    return receipt
