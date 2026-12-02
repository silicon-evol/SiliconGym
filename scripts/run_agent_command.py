#!/usr/bin/env python3
"""Trusted Docker dispatch shim; ownership/cleanup belong to durable_process.

Invoked only by DockerAgentExecutor inside a monitored process job, never as an
Agent-mounted tool. Model argv is passed after the fixed image, not to a host
shell. Container creation is registered BEFORE dispatch for crash-safe cleanup.
"""
import json
import os
from pathlib import Path
import selectors
import subprocess
import sys

if __package__ in (None, ''):
    sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from veriloggym._runtime.durable_process import register_container, write
from veriloggym._runtime.resource_limits import process_arguments


def execute(executable, name, output, maximum, command, limits):
    """Capture bounded output OUTSIDE the container, never mounting receipts.

    The fixed shell prefix distinguishes tool output from Docker setup errors.
    Both streams are drained even after truncation, so output cannot deadlock
    or grow host logs. The existing durable action timeout bounds execution.
    """
    output, maximum = Path(output), int(maximum)
    marker = b'\x1eVG-BASH-READY\n'
    wrapper = 'printf "\\036VG-BASH-READY\\n"; exec /bin/bash --noprofile --norc -c "$1"'
    # docker exec does not inherit rlimits from the container's main process.
    # Reapply the same child-only policy; the Docker client stays unrestricted.
    child = process_arguments(['/bin/bash', '--noprofile', '--norc', '-c', wrapper,
                               'agent-bash', command], json.loads(limits))
    process = subprocess.Popen([executable, 'exec', '--workdir', '/runfiles', name,
        *child],
        stdout=subprocess.PIPE, stderr=subprocess.PIPE)
    prefix, ready = bytearray(), False
    with selectors.DefaultSelector() as selector, \
            (output / 'stdout.log').open('xb') as out, (output / 'stderr.log').open('xb') as err:
        for source, target in ((process.stdout, out), (process.stderr, err)):
            selector.register(source, selectors.EVENT_READ, [target, maximum // 2])
        while selector.get_map():
            for key, _ in selector.select():
                data = os.read(key.fileobj.fileno(), 8192)
                if not data:
                    selector.unregister(key.fileobj)
                    continue
                if key.fileobj is process.stdout and not ready:
                    need = len(marker) - len(prefix)
                    prefix.extend(data[:need])
                    data = data[need:]
                    if len(prefix) < len(marker):
                        continue
                    if bytes(prefix) != marker:
                        raise RuntimeError('Docker exec did not start the sandbox shell')
                    ready = True
                    write(output / 'started.json', {'started': True})
                target, remaining = key.data
                target.write(data[:remaining])
                key.data[1] = max(0, remaining - len(data))
    code = process.wait()
    process.stdout.close()
    process.stderr.close()
    if not ready:
        raise RuntimeError('Docker exec failed before starting the sandbox shell')
    return code


def main():
    if sys.argv[1] == 'exec':
        return execute(*sys.argv[2:])
    name, executable, arguments = sys.argv[1:]
    label = register_container(name)
    if label is None:
        raise RuntimeError('Agent container dispatch requires its durable process owner')
    return subprocess.call([executable, 'run', '--name', name, '--label', label, *json.loads(arguments)])


if __name__ == '__main__':
    sys.exit(main())
