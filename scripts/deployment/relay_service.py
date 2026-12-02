#!/usr/bin/env python3
"""Bounded lifecycle for the existing EDA-side bridge (Linux, trusted operator)."""
from __future__ import annotations

import argparse
import json
import os
from pathlib import Path
import pwd
import socket
import stat
import struct
import sys
import time

ROOT = Path(__file__).resolve().parents[2]
if __package__ in (None, ''):
    sys.path.insert(0, str(ROOT))
from veriloggym._runtime import durable_process
from veriloggym._runtime.file_io import read_document_bytes

BRIDGE = ROOT / 'scripts/integrations/remote/bridge.py'
TERMINAL = {'exited', 'failed', 'cancelled', 'timed-out', 'lost'}


def owned_job(job):
    request = durable_process.spec(job)['request']
    command = request['command']
    if (len(command) != 7 or command[1:6] != ['-I', '-B', str(BRIDGE), 'serve', '--profile']
            or request['cwd'] != str(ROOT)):
        raise ValueError('not a relay job owned by this checkout')
    return request


def ready(path, status):
    """An inode is not readiness: connect and match the supervised child PID."""
    child = (status.get('heartbeat') or {}).get('child')
    if not child or not durable_process.alive(child):
        return False
    try:
        info = path.lstat()
        if not stat.S_ISSOCK(info.st_mode) or info.st_uid != os.getuid():
            raise ValueError('relay socket must be owned by the current user')
        with socket.socket(socket.AF_UNIX) as connection:
            connection.settimeout(.2)
            connection.connect(str(path))
            pid, uid, _ = struct.unpack('3i', connection.getsockopt(socket.SOL_SOCKET, socket.SO_PEERCRED, 12))
        return pid == child['pid'] and uid == os.getuid()
    except (FileNotFoundError, ConnectionRefusedError, BlockingIOError, socket.timeout):
        return False  # a busy socket whose backlog is full is not ready yet


def start(profile, job, seconds, ready_seconds=20):
    profile = profile.resolve(strict=True)
    data, _ = read_document_bytes(profile, max_bytes=64 * 1024)
    config = json.loads(data)
    if not isinstance(config, dict) or config.get('schema_version') != 1 or not isinstance(config.get('socket'), str):
        raise ValueError('use the existing bridge JSON profile format')
    path = Path(config['socket'])
    path = path if path.is_absolute() else profile.parent / path
    job.mkdir(parents=True, mode=0o700, exist_ok=False)
    # Do not persist the operator shell's tokens/SSH agent/license environment.
    environment = {'PATH': str(Path(sys.executable).parent) + ':/usr/local/bin:/usr/bin:/bin',
                   'HOME': str(Path.home()), 'USER': pwd.getpwuid(os.getuid()).pw_name,
                   'LANG': 'C.UTF-8', 'PYTHONDONTWRITEBYTECODE': '1'}
    durable_process.submit(job, [sys.executable, '-I', '-B', str(BRIDGE), 'serve', '--profile', str(profile)],
        cwd=ROOT, environment=environment, stdout=job / 'stdout.log', stderr=job / 'stderr.log', timeout=seconds)
    deadline = time.monotonic() + ready_seconds
    try:
        while time.monotonic() < deadline:
            state = durable_process.status(job)
            if state['status'] in TERMINAL:
                raise RuntimeError('relay exited before readiness; inspect the job logs and receipt')
            if ready(path, state):
                return {**state, 'ready': True, 'job': str(job)}
            time.sleep(.1)
        raise TimeoutError('relay readiness expired; inspect the job logs and receipt')
    except BaseException:
        # This new job only; never terminate another process using the socket.
        durable_process.cancel(job)
        raise


def stop(job, wait_seconds=20):
    owned_job(job)
    durable_process.cancel(job)
    deadline = time.monotonic() + wait_seconds
    while time.monotonic() < deadline:
        state = durable_process.status(job)
        if state['status'] in TERMINAL:
            return state
        time.sleep(.1)
    raise TimeoutError('stop requested but not yet settled; query the same job')


def positive(value):
    number = int(value)
    if number <= 0:
        raise argparse.ArgumentTypeError('must be a positive integer')
    return number


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    commands = parser.add_subparsers(dest='action', required=True)
    begin = commands.add_parser('start')
    begin.add_argument('--profile', type=Path, required=True)
    begin.add_argument('--seconds', type=positive, required=True, help='service lifetime, not candidate EDA timeout')
    begin.add_argument('--ready-seconds', type=positive, default=20)
    for command in (begin, commands.add_parser('status'), commands.add_parser('stop')):
        command.add_argument('--job', type=Path, required=True, help='new directory per service start')
    args = parser.parse_args()
    job = args.job.absolute()
    if args.action == 'start':
        value = start(args.profile, job, args.seconds, args.ready_seconds)
    elif args.action == 'stop':
        value = stop(job)
    else:
        owned_job(job)
        value = durable_process.status(job)
    print(json.dumps(value))


if __name__ == '__main__':
    main()
