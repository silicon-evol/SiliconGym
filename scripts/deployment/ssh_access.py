#!/usr/bin/env python3
"""Render private SSH access files; never install keys or change host networking."""
from __future__ import annotations

import argparse
import base64
from datetime import datetime, timezone
import ipaddress
import json
import os
from pathlib import Path
import re
import shlex
import stat
import struct
import sys

ROOT = Path(__file__).resolve().parents[2]


def write_new(path, value):
    descriptor = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
    with os.fdopen(descriptor, 'w') as stream:
        stream.write(value)


def ssh_path(path):
    value = str(path.absolute())
    # Avoid OpenSSH token/environment expansion and configuration injection.
    if any(c in value for c in '\n\r\x00"\\%$~'):
        raise ValueError('unsupported SSH path characters')
    return '"' + value + '"'


def client(host, user, identity, known_hosts, output, port=22, socks_port=None, control_persist_seconds=None):
    host = str(ipaddress.ip_address(host))
    if not re.fullmatch(r'[a-zA-Z_][a-zA-Z0-9_.-]*', user):
        raise ValueError('invalid SSH user')
    if not 1 <= port <= 65535 or (socks_port is not None and not 1 <= socks_port <= 65535):
        raise ValueError('invalid TCP port')
    for path in (identity, known_hosts):
        info = path.lstat()
        if not stat.S_ISREG(info.st_mode) or info.st_uid != os.getuid() or not info.st_size:
            raise ValueError('identity and pinned known_hosts must be owned nonempty regular files')
    if stat.S_IMODE(identity.stat().st_mode) != 0o600:
        raise ValueError('dedicated private key must have mode 600')
    output = output.absolute()
    multiplex = ['  ControlMaster no', '  ControlPath none', '  ControlPersist no']
    if control_persist_seconds is not None:
        if type(control_persist_seconds) is not int or control_persist_seconds <= 0:
            raise ValueError('control persistence must be a positive number of seconds')
        control = output / 'cm'
        # One host/identity per new private directory; leave room for OpenSSH's
        # temporary socket suffix within Linux's Unix socket pathname limit.
        if len(os.fsencode(control)) > 80:
            raise ValueError('use a shorter output path for the SSH control socket (at most 80 bytes)')
        multiplex = ['  ControlMaster auto', '  ControlPath ' + ssh_path(control),
                     f'  ControlPersist {control_persist_seconds}']
    lines = ['Host gym-eda', f'  HostName {host}', f'  User {user}', f'  Port {port}',
             '  IdentityFile ' + ssh_path(identity), '  IdentitiesOnly yes', '  BatchMode yes',
             '  ForwardAgent no', '  ClearAllForwardings yes', '  RequestTTY no',
             '  StrictHostKeyChecking yes', '  GlobalKnownHostsFile /dev/null',
             '  UserKnownHostsFile ' + ssh_path(known_hosts), '  ConnectTimeout 10',
             '  ServerAliveInterval 15', '  ServerAliveCountMax 2']
    lines.extend(multiplex)
    if socks_port is not None:
        lines.append(f'  ProxyCommand /usr/bin/nc -X 5 -x 127.0.0.1:{socks_port} %h %p')
    output.mkdir(mode=0o700, parents=True, exist_ok=False)
    output.chmod(0o700)  # exact mode: do not inherit a parent's setgid bit
    write_new(output / 'ssh_config', '\n'.join(lines) + '\n')
    write_new(output / 'command.json', json.dumps(['ssh', '-F', str(output / 'ssh_config'), '-T', 'gym-eda']) + '\n')


def authorized_key(public_key, source, expires, profile, output):
    if output.name == 'authorized_keys':
        raise ValueError('render to a separate file for review, not authorized_keys')
    source = str(ipaddress.ip_address(source))  # Exact source only, no wildcard grant.
    expiry = datetime.strptime(expires, '%Y%m%d%H%M%SZ').replace(tzinfo=timezone.utc)
    if expiry <= datetime.now(timezone.utc):
        raise ValueError('SSH key expiry must be in the future and explicitly UTC')
    raw = public_key.read_text()
    fields = raw.strip().split()
    if len(raw.splitlines()) != 1 or len(fields) < 2 or fields[0] != 'ssh-ed25519':
        raise ValueError('supply one plain Ed25519 public key, without authorized_keys options')
    key = base64.b64decode(fields[1], validate=True)
    prefix = struct.pack('!I', 11) + b'ssh-ed25519' + struct.pack('!I', 32)
    if len(key) != len(prefix) + 32 or not key.startswith(prefix):
        raise ValueError('invalid Ed25519 public key encoding')
    profile = profile.resolve(strict=True)
    argv = [sys.executable, '-I', '-B', str(ROOT / 'scripts/integrations/remote/bridge.py'),
            'call', '--profile', str(profile)]
    if any(any(c in arg for c in '\n\r\x00') for arg in argv):
        raise ValueError('invalid forced-command path')
    command = shlex.join(argv).replace('\\', '\\\\').replace('"', '\\"')
    # Ignore the input comment. Only a public key is read; no private key handling.
    entry = f'restrict,from="{source}",expiry-time="{expires}",command="{command}" ssh-ed25519 {fields[1]} gym-relay\n'
    write_new(output, entry)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    commands = parser.add_subparsers(dest='action', required=True)
    training = commands.add_parser('client', help='run on the training host')
    training.add_argument('--host', required=True, help='verified EDA-host IP, e.g. its tailnet address')
    training.add_argument('--user', required=True)
    training.add_argument('--identity', type=Path, required=True)
    training.add_argument('--known-hosts', type=Path, required=True)
    training.add_argument('--output', type=Path, required=True, help='new private directory')
    training.add_argument('--port', type=int, default=22)
    training.add_argument('--socks-port', type=int, help='optional loopback SOCKS5 proxy')
    training.add_argument('--control-persist-seconds', type=int,
                          help='opt in to SSH connection reuse; idle lifetime, not an RPC timeout')
    eda = commands.add_parser('authorized-key', help='run on the EDA host; render only, review before appending')
    eda.add_argument('--public-key', type=Path, required=True)
    eda.add_argument('--source', required=True, help='training-host source IP')
    eda.add_argument('--expires', required=True, help='YYYYMMDDHHMMSSZ')
    eda.add_argument('--profile', type=Path, required=True)
    eda.add_argument('--output', type=Path, required=True, help='new file, never authorized_keys itself')
    args = vars(parser.parse_args())
    action = args.pop('action')
    if action == 'client':
        client(**args)
    else:
        authorized_key(**args)
    print('Rendered private access files; no key was installed and no network setting changed.')


if __name__ == '__main__':
    main()
