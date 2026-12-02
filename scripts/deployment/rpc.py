#!/usr/bin/env python3
"""Record one existing RemoteGymClient call; no retry policy or model loop."""
from __future__ import annotations

import argparse
from datetime import datetime, timezone
import json
import os
from pathlib import Path
import sys
import time

if __package__ in (None, ''):
    sys.path.insert(0, str(Path(__file__).resolve().parents[2]))
from veriloggym._runtime.file_io import atomic_write_bytes, parse_document, read_document_bytes
from veriloggym.remote import RemoteGymClient, MAX_REQUEST

METHODS = {'open', 'inputs', 'begin_edit', 'bash', 'action_result', 'edit_status',
           'finish_round', 'submit', 'status', 'resume', 'wait', 'finish', 'request',
           'trajectory', 'feedback_files'}


def call(command_file, request_file, result_file, timeout=60):
    raw, digest = read_document_bytes(request_file, max_bytes=MAX_REQUEST)
    request = parse_document(raw.decode('utf-8'), json_format=True)
    if (not isinstance(request, dict) or set(request) != {'method', 'arguments'}
            or not isinstance(request['method'], str) or request['method'] not in METHODS
            or not isinstance(request['arguments'], dict)):
        raise ValueError('request must contain a public client method and its arguments')
    raw_command, _ = read_document_bytes(command_file, max_bytes=64 * 1024)
    command = parse_document(raw_command.decode('utf-8'), json_format=True)
    client = RemoteGymClient(command, timeout_seconds=timeout)
    event = {'started_at': datetime.now(timezone.utc).isoformat(), 'request': request,
             'request_sha256': digest, 'status': 'started'}
    before = time.monotonic()
    # Claim before dispatch; if interrupted, query the original request/action.
    descriptor = os.open(result_file, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
    with os.fdopen(descriptor, 'w') as stream:
        json.dump(event, stream, ensure_ascii=False, indent=2)
        stream.flush()
        os.fsync(stream.fileno())
    try:
        event['result'] = getattr(client, request['method'])(**request['arguments'])
        event['status'] = 'completed'
        return event['result']
    except Exception as exc:
        # The existing client exposes bounded public errors, not raw SSH stderr.
        event.update(status='error', error={'type': type(exc).__name__, 'text': str(exc)})
        raise
    finally:
        event.update(finished_at=datetime.now(timezone.utc).isoformat(), wall_seconds=time.monotonic() - before)
        atomic_write_bytes(result_file, (json.dumps(event, ensure_ascii=False, indent=2) + '\n').encode(), mode=0o600)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--command', type=Path, required=True, help='trusted transport argv JSON, not model input')
    parser.add_argument('--request', type=Path, required=True, help='method/arguments JSON')
    parser.add_argument('--result', type=Path, required=True, help='new private result file; never overwritten')
    parser.add_argument('--timeout-seconds', type=float, default=60, help='per-RPC transport timeout, not EDA budget')
    args = parser.parse_args()
    result = call(args.command, args.request, args.result, args.timeout_seconds)
    print(json.dumps(result, ensure_ascii=False, indent=2))


if __name__ == '__main__':
    main()
