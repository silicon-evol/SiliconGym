"""Authorized Agent mounts and managed editing executors.

This module neither samples Instances nor dispatches EDA. It projects exactly
one Record's allowed public files and optional authorized feedback history.
"""
from __future__ import annotations

import csv
import hashlib
import json
import os
from pathlib import Path, PurePosixPath
import shutil
import subprocess
import sys
import time
import uuid

from veriloggym._runtime.project_paths import REPO_ROOT
from veriloggym._runtime.record_store import checked_path
from veriloggym._runtime import protocol_runtime as runtime
from .types import CommandModelAdapter, GymError, ModelContext
from . import feedback_history

AGENT_ACCESS_HEADER = runtime.AGENT_ACCESS_HEADER

class BubblewrapAgentExecutor:
    """Mount exactly one Record's declared Agent view in a fresh namespace."""

    def __init__(self, executable: str | Path | None = None, *, resource_limits=None) -> None:
        from veriloggym._runtime import resource_limits as budgets
        self.resource_limits = budgets.resolve(resource_limits, defaults=budgets.CANDIDATE_LIMITS)
        unsupported = set(self.resource_limits) - set(budgets.CANDIDATE_LIMITS) - {'min_free_bytes'}
        if unsupported:
            raise GymError('bubblewrap does not enforce these resource limits: '
                           + ', '.join(sorted(unsupported)))
        selected = str(executable) if executable is not None else shutil.which("bwrap")
        if not selected:
            raise GymError("bubblewrap is required for the sandboxed Agent executor")
        path = Path(selected).resolve()
        if not path.is_file() or not os.access(path, os.X_OK):
            raise GymError(f"bubblewrap is not executable: {path}")
        if not Path("/usr").is_dir():
            raise GymError("Agent executor requires a /usr runtime tree")
        self.executable = path

    @staticmethod
    def _safe_guest_path(value: str) -> str:
        if not value.startswith("/") or "\\" in value or "\x00" in value:
            raise GymError(f"agent-view contains an unsafe guest path: {value!r}")
        parsed = PurePosixPath(value)
        if value != parsed.as_posix() or value == "/" or ".." in parsed.parts:
            raise GymError(f"agent-view contains a noncanonical guest path: {value!r}")
        return value

    def _mounts(self, record: runtime.RecordContext) -> list[tuple[str, Path, str]]:
        view_path = record.record_dir / "agent" / "access.tsv"
        if not view_path.is_file() or view_path.is_symlink():
            raise GymError(f"Record has no trustworthy agent/access.tsv: {record.record_id}")
        rows: list[tuple[str, Path, str]] = []
        seen_guest: set[str] = set()
        with view_path.open(encoding="utf-8", newline="") as stream:
            reader = csv.DictReader(stream, delimiter="\t")
            if tuple(reader.fieldnames or ()) != AGENT_ACCESS_HEADER:
                raise GymError("agent/access.tsv header is invalid")
            for line_number, row in enumerate(reader, start=2):
                if None in row or any(value is None for value in row.values()):
                    raise GymError(f"agent/access.tsv line {line_number} has extra fields")
                guest = self._safe_guest_path(row["guest_path"])
                if guest in seen_guest:
                    raise GymError(f"agent/access.tsv repeats guest path: {guest}")
                if row["access"] not in {"read-only", "read-write"}:
                    raise GymError(f"agent/access.tsv line {line_number} has invalid access")
                if row["path_base"] != "record":
                    raise GymError("Agent mounts must use Record-local public copies")
                host = checked_path(record.record_dir, row["relative_path"], regular=False)
                if not host.exists():
                    raise GymError(
                        f"agent/access.tsv line {line_number} has unavailable path"
                    )
                host = host.resolve(strict=True)
                rows.append((guest, host, row["access"]))
                seen_guest.add(guest)

        expected = {
            "/runfiles": (record.runfiles_dir.resolve(), "read-write"),
            "/scratch": ((record.record_dir / "agent/scratch").resolve(), "read-write"),
            "/task": ((record.record_dir / "agent" / "files").resolve(), "read-only"),
            "/feedback": ((record.record_dir / "feedback").resolve(), "read-only"),
        }
        by_guest = {guest: (host, access) for guest, host, access in rows}
        for guest, expected_value in expected.items():
            if by_guest.get(guest) != expected_value:
                raise GymError(f"agent/access.tsv has an invalid managed mount: {guest}")

        for guest, host, access in rows:
            if guest in expected:
                continue
            if access != "read-only" or not (guest == "/source" or guest.startswith("/source/")):
                raise GymError(f"agent/access.tsv declares an unauthorized mount: {guest}")
            if host != record.record_dir / ("agent" + guest):
                raise GymError(f"Agent source must use its designated public copy: {guest}")
            if any(other != guest and other.startswith(guest + '/') for other in by_guest):
                raise GymError("overlapping Agent source mounts are not allowed")
        return rows

    def command(
        self,
        record: runtime.RecordContext,
        context: ModelContext,
        model: CommandModelAdapter,
        *, network: bool = False, proc: bool = True, resource_limits=None,
    ) -> list[str]:
        mounts = self._mounts(record)
        history_mounts = (feedback_history.authorized_mounts(record, context)
                          if context.feedback_history_sha256 is not None else [])
        command = [
            str(self.executable),
            "--unshare-user",
            "--unshare-pid",
            "--unshare-ipc",
            "--unshare-uts",
            "--die-with-parent",
            "--new-session",
            "--cap-drop",
            "ALL",
            "--clearenv",
            "--ro-bind",
            "/usr",
            "/usr",
            "--symlink",
            "usr/bin",
            "/bin",
            "--symlink",
            "usr/lib",
            "/lib",
            "--symlink",
            "usr/lib64",
            "/lib64",
            "--proc" if proc else "--dir",
            "/proc",
            "--dev",
            "/dev",
            "--size",
            str(self.resource_limits['tmp_bytes']),
            "--tmpfs",
            "/tmp",
            "--dir",
            "/tmp/home",
            "--dir",
            "/home",
        ]
        if not network:
            command.insert(1, "--unshare-net")
        for guest, host, access in sorted(
            mounts, key=lambda row: (row[0].count("/"), row[0])
        ):
            command.extend(
                ["--bind" if access == "read-write" else "--ro-bind", str(host), guest]
            )
        if history_mounts:
            # Overlay only this empty mountpoint, never the whole feedback or
            # ancestor directory. File bytes are bound from their publications.
            command.extend(["--tmpfs", "/feedback/history"])
            for guest, host, _access in history_mounts:
                command.extend(["--ro-bind", str(host), guest])
            command.extend(["--remount-ro", "/feedback/history"])
        environment = self._environment(record, context, bool(history_mounts))
        for name, value in environment.items():
            command.extend(["--setenv", name, value])
        command.extend(["--chdir", "/runfiles", "--"])
        command.extend(model.command_for(context))
        return command

    @staticmethod
    def _environment(record, context, history=False):
        environment = {
            "PATH": "/usr/bin:/bin",
            "HOME": "/tmp/home",
            "TMPDIR": "/tmp",
            "LANG": "C.UTF-8",
            "VG_BATCH_ID": context.batch_id,
            "VG_BATCH_INDEX": str(context.batch_index),
            "VG_ITEM_INDEX": str(context.item_index),
            "VG_ROUND_INDEX": str(context.round_index),
            "VG_REQUEST_ID": context.request_id or "",
            "VG_INSTANCE_ID": context.instance_id,
            "VG_DEFINITION_SHA256": context.definition_sha256,
            "VG_WORK_ID": context.work_id,
            "VG_RECORD_ID": context.record_id,
            "VG_PARENT_RECORD_ID": context.parent_record_id or "",
            "VG_RUNFILES_DIR": "/runfiles",
            "VG_SCRATCH_DIR": "/scratch",
            "VG_AGENT_FILES_DIR": "/task",
            "VG_FEEDBACK_DIR": "/feedback",
            "VG_PREVIOUS_FEEDBACK": (
                "/feedback/previous.yaml"
                if (record.record_dir / "feedback" / "previous.yaml").is_file()
                else ""
            ),
        }
        if history:
            environment.update(VG_FEEDBACK_HISTORY_INDEX="/feedback/history.json",
                               VG_FEEDBACK_TOOL=feedback_history.GUEST_TOOL)
        return environment


class DockerAgentExecutor(BubblewrapAgentExecutor):
    """Same authorized view in a separate nonprivileged, hard-bounded container.

The trusted controller uses Docker; the Agent never mounts its socket, private
Instance, Registry, credentials or manager filesystem. No DinD or host profile
relaxation. Interactive edits reuse one container owned by the durable monitor;
the command adapter can still run a single managed invocation.
"""
    def __init__(self, image, *, resource_limits=None):
        from veriloggym._runtime import resource_limits as budgets
        if not isinstance(image, str) or not image.startswith('sha256:') or len(image) != 71 or any(c not in '0123456789abcdef' for c in image[7:]):
            raise GymError('Agent image must be a locally prepared, immutable sha256 image ID')
        self.image = image
        selected = shutil.which('docker')
        if not selected:
            raise GymError('Docker is required for the container Agent executor')
        self.executable = Path(selected).resolve()
        defaults = {**budgets.CANDIDATE_LIMITS, 'memory_bytes': 1024**3, 'swap_bytes': 0, 'pids': 64}
        self.resource_limits = budgets.resolve(resource_limits, defaults=defaults)
        if not all(k in self.resource_limits for k in ('memory_bytes', 'pids')):
            raise GymError('Agent containers require memory/PID limits')

    def command_caps(self):
        return {**{k: self.resource_limits[k] for k in ('memory_bytes', 'pids')}, 'scope': 'round-container'}

    def command(self, record, context, model, *, network=False, proc=False, resource_limits=None,
                container_name=None):
        from veriloggym._runtime import resource_limits as budgets
        if network:
            raise GymError('Agent containers do not permit networking')
        if os.getuid() == 0:
            raise GymError('Agent containers require a non-root Runtime user')
        mounts = self._mounts(record)
        history = (feedback_history.authorized_mounts(record, context)
                   if context.feedback_history_sha256 is not None else [])
        # Docker cannot create nested targets inside the read-only /feedback
        # bind. Reuse the verified mount list, preparing ONLY empty targets.
        # Historical bytes stay at their public sources; Bubblewrap needs no
        # placeholders because it overlays a private tmpfs on this directory.
        for guest, _source, _access in history:
            if guest.startswith('/feedback/history/'):
                target = checked_path(record.record_dir, guest.lstrip('/'), regular=False)
                target.parent.mkdir(parents=True, exist_ok=True)
                if target.exists():
                    if not target.is_file() or target.stat().st_size != 0:
                        raise GymError('Feedback mountpoint is not empty')
                else:
                    runtime.atomic_write_bytes(target, b'', mode=0o444)
        arguments = ['--rm', '--init', '--pull', 'never', '--read-only', '--network', 'none',
            '--cap-drop', 'ALL', '--security-opt', 'no-new-privileges', '--user', f'{os.getuid()}:{os.getgid()}',
            '--cpus', '2', *budgets.docker_arguments(resource_limits or self.resource_limits), '--workdir', '/runfiles']
        for guest, host, access in sorted(mounts + history, key=lambda row: (row[0].count('/'), row[0])):
            if any(char in str(host) + guest for char in ('\n', ',', ':')):
                raise GymError('Agent mount path is not representable safely')
            arguments.extend(['--mount', f'type=bind,source={host},target={guest}' +
                              (',readonly' if access == 'read-only' else '')])
        for key, value in self._environment(record, context, bool(history)).items():
            if key != 'PATH':  # Keep the pinned EDA image's tool paths, never the host PATH.
                arguments.extend(['--env', key + '=' + value])
        limits = resource_limits or self.resource_limits
        child = budgets.process_arguments(list(model.command_for(context)), limits)
        arguments.extend(['--entrypoint', child[0], self.image, *child[1:]])
        return [sys.executable, str(REPO_ROOT / 'scripts/run_agent_command.py'),
                container_name or 'vg-agent-' + uuid.uuid4().hex, str(self.executable), json.dumps(arguments)]

    def start(self, record, context, directory, *, timeout, admission=None):
        """One durable owner for the entire editing container, including idle time."""
        from veriloggym._runtime import durable_process
        name = 'vg-agent-' + hashlib.sha256(str(directory).encode()).hexdigest()[:32]
        if not (directory / 'request.json').exists():
            model = CommandModelAdapter('editing-container',
                ['/bin/bash', '--noprofile', '--norc', '-c', 'mkdir -p /tmp/home; exec sleep infinity'])
            command = self.command(record, context, model, container_name=name)
            # The Go Docker client is not candidate code; its virtual address
            # space must not inherit the HDL process limit. Docker enforces the
            # actual container's memory/PID caps.
            limits = {k: v for k, v in self.resource_limits.items() if k != 'address_space_bytes'}
            durable_process.submit(directory, command, cwd=record.runfiles_dir,
                environment={'PATH': os.environ.get('PATH', '/usr/bin:/bin')},
                stdout=directory / 'stdout.log', stderr=directory / 'stderr.log',
                timeout=timeout, resource_limits=limits,
                watch_paths=(record.runfiles_dir, record.record_dir / 'agent/scratch', directory.parent),
                admission=admission)
        else:
            request = durable_process.spec(directory)['request']
            arguments = json.loads(request['command'][-1])
            if (request['command'][2] != name or self.image not in arguments
                    or request['cwd'] != str(record.runfiles_dir)):
                raise GymError('editing container differs from its recorded owner')
            durable_process.ensure_started(directory)  # Never redispatch a started job.
        return name

    def action_command(self, directory, command, output_dir, maximum):
        """Only docker exec; no mounts, new containers or formal EDA dispatch."""
        from veriloggym._runtime import durable_process
        job = durable_process.spec(directory)
        name = job['request']['command'][2]
        while True:
            state = durable_process.status(directory)
            if state['status'] not in ('running', 'queued', 'orphaned'):
                raise GymError('editing container has ended')
            if state['status'] == 'orphaned':
                durable_process.ensure_started(directory)
            probe = subprocess.run([str(self.executable), 'inspect', '--format',
                '{{.State.Running}} {{index .Config.Labels "org.veriloggym.process"}}', name],
                capture_output=True, text=True, timeout=5)
            if probe.returncode == 0 and probe.stdout.strip() == 'true ' + job['sha256']:
                break
            time.sleep(.05)  # The durable owner enforces the absolute round deadline.
        return [sys.executable, str(REPO_ROOT / 'scripts/run_agent_command.py'), 'exec',
                str(self.executable), name, str(output_dir), str(maximum), command,
                json.dumps(self.resource_limits)]

    @staticmethod
    def stop(directory):
        from veriloggym._runtime import durable_process
        if not (directory / 'request.json').exists():
            return None
        before = durable_process.status(directory)
        durable_process.cancel(directory)
        result = durable_process.wait(directory)
        if not durable_process.resources_settled(directory):
            durable_process._cleanup_resources(directory, durable_process.spec(directory)['sha256'])
        if not durable_process.resources_settled(directory):
            raise GymError('editing container cleanup is not confirmed; cannot seal')
        return before if before['status'] not in ('running', 'queued', 'orphaned') else result
