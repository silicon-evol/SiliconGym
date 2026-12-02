"""Stdlib-only single-user client; the SSH command is trusted deployment code.

No Registry, Instance, EDA paths or shared queue are needed on the trainer.
Each call uses a bounded, hash-checked frame. A connection/wait timeout means
unknown progress, never a zero reward or permission to create another candidate.
"""
from __future__ import annotations

from contextlib import nullcontext
import hashlib
import json
import math
import os
from pathlib import Path
import signal
import struct
import subprocess
import threading
import time
import uuid

MAX_REQUEST = 3 * 1024**2
MAX_REPLY = 16 * 1024**2
# These operations inspect committed state only; none launches or recovers EDA.
READ_ONLY_OPERATIONS = frozenset(('status', 'request', 'trajectory', 'feedback-files'))

# Model-facing tools; transport handles and idempotency IDs belong to the
# adapter, not to the model. Keep this module usable without Gym dependencies.
AGENT_TOOLS = [
    {'name': 'bash', 'description': 'Run ordinary Bash in the editing container. '
        '/task, declared /source paths and /feedback are read-only; /runfiles holds '
        'the final candidate and /scratch holds temporary files. Each call starts '
        'a fresh shell in /runfiles. Files persist, not shell variables or cwd. '
        'Use available EDA tools according to the task instructions. No host or network access.',
     'parameters': {'type': 'object', 'properties': {'command': {'type': 'string'}},
                    'required': ['command'], 'additionalProperties': False}},
]


def agent_prompt():
    """Reusable model instructions, separate from task data and tool schemas."""
    return (Path(__file__).parent / 'prompts/agent.md').read_text(encoding='utf-8')


class RemoteGymError(ValueError):
    def __init__(self, message, *, handle=None, fault=None):
        super().__init__(message)
        self.handle, self.fault = handle, fault


class RemoteWaitTimeout(TimeoutError):
    def __init__(self, handle):
        super().__init__('Remote wait expired; query/resume this handle, do not invent a reward')
        self.handle = handle


def encode(value, maximum=MAX_REPLY):
    data = bytearray()
    for chunk in json.JSONEncoder(sort_keys=True, ensure_ascii=False, allow_nan=False,
                                  separators=(',', ':')).iterencode(value):
        if len(chunk) > maximum - len(data):
            raise RemoteGymError('message exceeds the transport budget')
        data.extend(chunk.encode('utf-8'))
        if len(data) > maximum:
            raise RemoteGymError('message exceeds the transport budget')
    return bytes(data)


def _exact(stream, size):
    data = bytearray()
    while len(data) < size:
        chunk = stream.read(size - len(data))
        if not chunk:
            raise RemoteGymError('incomplete transport frame; outcome is unknown')
        data.extend(chunk)
    return bytes(data)


def write_frame(stream, value, maximum):
    data = encode(value, maximum)
    stream.write(struct.pack('!I', len(data)) + data + hashlib.sha256(data).digest())
    stream.flush()


def read_frame(stream, maximum):
    length, = struct.unpack('!I', _exact(stream, 4))
    if not 0 < length <= maximum:
        raise RemoteGymError('invalid transport frame size')
    data = _exact(stream, length)
    if _exact(stream, 32) != hashlib.sha256(data).digest():
        raise RemoteGymError('transport frame hash mismatch')
    def object_pairs(pairs):
        value = {}
        for key, item in pairs:
            if key in value:
                raise RemoteGymError('duplicate transport object key')
            value[key] = item
        return value
    def nonfinite(_):
        raise RemoteGymError('nonfinite transport value')
    value = json.loads(data, object_pairs_hook=object_pairs, parse_constant=nonfinite)
    if not isinstance(value, dict):
        raise RemoteGymError('transport message must be an object')
    return value


class RemoteGymClient:
    """Fixed-command RPC over SSH (or a local relay for deployment tests).

    ``command`` is an argv chosen by the deployer, NOT model-generated text.
    The command must invoke the trusted bridge's ``call --profile ...`` entry.
    SSH authenticates the operator; this is not a multi-tenant Agent shell.
    """
    def __init__(self, command, *, timeout_seconds=60, poll_seconds=.5, metrics=None):
        if (not isinstance(command, (tuple, list)) or not command
                or any(not isinstance(a, str) or not a or '\0' in a for a in command)):
            raise RemoteGymError('a fixed transport command argv is required')
        if any(type(v) not in (int, float) or not math.isfinite(v) or v <= 0
               for v in (timeout_seconds, poll_seconds)):
            raise RemoteGymError('transport timeouts must be positive finite numbers')
        self.command, self.timeout, self.poll = tuple(command), timeout_seconds, poll_seconds
        self.metrics = metrics

    def _measure(self, name):
        return nullcontext() if self.metrics is None else self.metrics.measure(name)

    def _call(self, operation, arguments, *, timeout=None):
        document = dict(schema_version=1, call_id='call-' + uuid.uuid4().hex,
                        operation=operation, arguments=arguments)
        expected = hashlib.sha256(encode(document, MAX_REQUEST)).hexdigest()
        # This is Popen latency, NOT the child's entire Python import/startup.
        # reply_wait_and_decode includes remaining relay startup/IO/server time.
        with self._measure('transport.' + operation + '.popen'):
            process = subprocess.Popen(self.command, stdin=subprocess.PIPE, stdout=subprocess.PIPE,
                                       stderr=subprocess.PIPE, start_new_session=True)
        # Drain diagnostics without storing them or exposing private SSH/server
        # messages. The timer kills only this connection's owned local group.
        def drain():
            try:
                while process.stderr.read(8192):
                    pass
            except (OSError, ValueError):
                pass
        reader = threading.Thread(target=drain, daemon=True)
        reader.start()
        expired = threading.Event()
        def stop():
            expired.set()
            if process.poll() is None:
                try:
                    os.killpg(process.pid, signal.SIGKILL)
                except ProcessLookupError:
                    pass
        timer = threading.Timer(self.timeout if timeout is None else timeout, stop)
        timer.start()
        try:
            with self._measure('transport.' + operation + '.send'):
                write_frame(process.stdin, document, MAX_REQUEST)
                process.stdin.close()
            with self._measure('transport.' + operation + '.reply_wait_and_decode'):
                reply = read_frame(process.stdout, MAX_REPLY)
            with self._measure('transport.' + operation + '.eof_and_exit'):
                if process.stdout.read(1) or process.wait() != 0:
                    raise RemoteGymError('invalid transport reply or connection failure')
            if (reply.get('schema_version') != 1 or reply.get('call_id') != document['call_id']
                    or reply.get('request_sha256') != expected or type(reply.get('ok')) is not bool):
                raise RemoteGymError('transport reply identity mismatch')
            if not reply['ok']:
                raise RemoteGymError(reply['error']['text'], fault=reply['error'])
            return reply['result']
        except (OSError, ValueError) as exc:
            if expired.is_set():
                raise RemoteWaitTimeout(arguments) from exc
            if isinstance(exc, RemoteGymError):
                raise
            raise RemoteGymError('transport failed; query the original identity') from exc
        finally:
            timer.cancel()
            timer.join()
            if process.poll() is None:
                stop()
            process.wait()
            for stream in (process.stdin, process.stdout, process.stderr):
                stream.close()
            reader.join(timeout=1)

    def open(self, *, open_id, dataset, split, batch_size=1, seed=42, batch_index=0,
             instance_ids=None, max_rounds=2, candidates_per_round=1,
             completion_mode='selected-branch', model_identity=None):
        """EDA-side Dataset selection; repeat the SAME open_id after disconnect."""
        return self._call('open', dict(open_id=open_id, dataset=dataset, split=split,
            batch_size=batch_size, seed=seed, batch_index=batch_index, instance_ids=instance_ids,
            max_rounds=max_rounds, candidates_per_round=candidates_per_round,
            completion_mode=completion_mode, model_identity=model_identity or {}))

    def inputs(self, request_id):
        return self._call('inputs', {'request_id': request_id})

    def begin_edit(self, request_id, *, submission_id, item_index, round_index,
                   generation_index, group_id, parent_submission_id=None,
                   sample_id='', generation_id='', prompt=None):
        """Start/resume one mutable draft; budgets come from the EDA deployer."""
        options = dict(submission_id=submission_id, item_index=item_index, round_index=round_index,
            generation_index=generation_index, group_id=group_id, parent_submission_id=parent_submission_id,
            sample_id=sample_id, generation_id=generation_id, prompt=prompt)
        return self._call('begin-edit', dict(request_id=request_id, options=options))

    def bash(self, handle, *, action_id, command):
        """Run Bash. Only the adapter supplies handle/action_id."""
        return self._call('bash', dict(handle=dict(handle), action_id=action_id, command=command))

    def action_result(self, handle, action_id):
        return self._call('action-result', dict(handle=dict(handle), action_id=action_id))

    def edit_status(self, handle):
        return self._call('edit-status', dict(handle=dict(handle)))

    def finish_round(self, handle, *, finish_id, response='', reason=None):
        """Trainer-only end notification, never a model-facing tool.

        The adapter interprets native model termination. Abnormal endings use
        timed-out/nonzero-exit/resource-limit, not a model-generated end token.
        """
        return self._call('finish-round', dict(handle=dict(handle), finish_id=finish_id,
                                             response=response, _reason=reason))

    def submit(self, request_id, **completion):
        """Accept a COMPLETE snapshot asynchronously, returning a durable handle."""
        digest = hashlib.sha256(encode(completion, MAX_REQUEST)).hexdigest()
        handle = self._call('submit', {'request_id': request_id, 'completion': completion})
        if handle != dict(request_id=request_id, submission_id=completion['submission_id'], payload_sha256=digest):
            raise RemoteGymError('submission receipt identity mismatch')
        return handle

    def status(self, handle):
        result = self._call('status', dict(handle))
        return self._checked_status(handle, result)

    @staticmethod
    def _checked_status(handle, result):
        if result.get('handle') != handle:
            raise RemoteGymError('completion status identity mismatch', handle=handle)
        if result.get('status') == 'completed' and (
                not isinstance(result.get('result'), dict) or any(
                    result['result'].get(key) != handle[key] for key in
                    ('request_id', 'submission_id', *(['call_id'] if 'call_id' in handle else [])))):
            raise RemoteGymError('completed result identity mismatch', handle=handle)
        return result

    def resume(self, handle):
        """Explicit recovery of accepted input; the Runtime resumes the same Run."""
        return self._call('resume', dict(handle))

    def wait(self, handle, *, timeout_seconds=600):
        if type(timeout_seconds) not in (int, float) or not math.isfinite(timeout_seconds) or timeout_seconds <= 0:
            raise RemoteGymError('wait timeout must be positive and finite')
        deadline = time.monotonic() + timeout_seconds
        while True:
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                raise RemoteWaitTimeout(handle)
            result = self._checked_status(handle, self._call('status', dict(handle),
                                                           timeout=min(self.timeout, remaining)))
            if result['status'] == 'completed':
                return result['result']
            if result['status'] in ('fault', 'paused'):
                raise RemoteGymError('Remote completion needs explicit recovery; no terminal reward',
                                     handle=handle, fault=result.get('error'))
            time.sleep(min(self.poll, max(0, deadline - time.monotonic())))

    def finish(self, request_id, *, item_index=0, terminal_submission_id=None, call_id='default'):
        return self._call('finish', dict(request_id=request_id, item_index=item_index,
                                         terminal_submission_id=terminal_submission_id, call_id=call_id))

    def request(self, request_id):
        return self._call('request', {'request_id': request_id})

    def trajectory(self, handle, *, include_diff=False):
        return self._call('trajectory', {'handle': dict(handle), 'include_diff': include_diff})

    def feedback_files(self, request_id, *, item_index=0, round_index=0, filename=None):
        return self._call('feedback-files', dict(request_id=request_id, item_index=item_index,
                                                round_index=round_index, filename=filename))
