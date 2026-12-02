#!/usr/bin/env python3
"""Resolve four-layer Environments and materialize Execution-local worktrees.

The deployment mapping is intentionally separate from persisted Execution
evidence.  Host paths, credentials, and mutable image references are consumed
only while resolving resources; ``execution-environment.yaml`` contains logical
identities, content hashes, immutable runtime IDs, and Execution-relative paths.
"""

from __future__ import annotations

try:
    from _bootstrap import register_script_module
except ModuleNotFoundError:
    from veriloggym._runtime._bootstrap import register_script_module
register_script_module(__name__, __file__)

import argparse
import csv
import json
import os
import shutil
import stat
import subprocess
import sys
import tempfile
import time
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Iterator, Sequence

from veriloggym._runtime import protocol_runtime as runtime, durable_process
from veriloggym._runtime.file_io import read_document_bytes
from veriloggym._runtime.trusted_host_environment import minimal_environment
from veriloggym._runtime.definition_files import candidate_scope, candidate_regular_paths, validate_candidate_bindings


REPO_ROOT = Path(__file__).resolve().parents[1]
DEFAULT_DEPLOYMENT = REPO_ROOT / "config" / "environment-deployments.yaml"
TREE_MANIFEST_HEADER = (
    "relative_path",
    "file_type",
    "mode",
    "sha256",
    "size_bytes",
    "link_target",
)
MATERIALIZATION_HEADER = (
    "entry_kind",
    "source_id",
    "destination_path",
    "sha256",
    "size_bytes",
)


class EnvironmentRuntimeError(ValueError):
    """Stable user-facing Environment resolution failure."""


class EnvironmentPreflightError(EnvironmentRuntimeError):
    """A deployment failure safe to expose through training Feedback."""

    def __init__(self, check: str, public_text: str, debug_text: str | None = None):
        super().__init__(debug_text or public_text)
        self.check = check
        self.public_text = public_text


def _validate_executable_reference(value: str, label: str) -> None:
    """Reject ambiguous relative paths while permitting pinned container paths."""

    if "/" not in value:
        return
    path = Path(value)
    if not path.is_absolute() or any(part in {"", ".", ".."} for part in path.parts[1:]):
        raise EnvironmentRuntimeError(f"{label} is not a safe absolute path: {value}")


@dataclass(frozen=True)
class ResolvedResources:
    deployment: dict[str, Any]
    tool: dict[str, Any]
    prepared: dict[str, Any] | None
    design_root: Path
    design_manifest: Path
    prepared_root: Path | None
    prepared_manifest: Path | None
    immutable_runtime_id: str | None
    verified_versions: list[dict[str, Any]]
    tool_preflight: dict[str, Any] | None = None


def _load_deployment(path: Path) -> dict[str, Any]:
    deployment = runtime.load_document(path, "environment-deployment")
    tool_ids = [entry["id"] for entry in deployment["tool_environments"]]
    prepared_ids = [entry["id"] for entry in deployment["prepared_environments"]]
    if len(tool_ids) != len(set(tool_ids)):
        raise EnvironmentRuntimeError("deployment contains duplicate Tool Environment IDs")
    if len(prepared_ids) != len(set(prepared_ids)):
        raise EnvironmentRuntimeError(
            "deployment contains duplicate Prepared Environment IDs"
        )
    for entry in deployment["tool_environments"]:
        for executable in entry["executables"]:
            _validate_executable_reference(
                executable, f"Tool Environment {entry['id']} executable"
            )
        for check in entry["version_checks"]:
            _validate_executable_reference(
                check["executable"],
                f"Tool Environment {entry['id']} version-check executable",
            )
        tool_ids = [check["tool_id"] for check in entry["version_checks"]]
        if len(tool_ids) != len(set(tool_ids)):
            raise EnvironmentRuntimeError(
                f"Tool Environment has duplicate version-check tool IDs: {entry['id']}"
            )
        if entry["kind"] == "local":
            if (
                entry["execution_platform"] is not None
                or entry["runtime_command"] is not None
                or entry["image_reference"] is not None
                or entry["image_id"] is not None
                or entry.get("image_manifest_path") is not None
                or not entry["executables"]
                or not entry["version_checks"]
            ):
                raise EnvironmentRuntimeError(
                    f"local Tool Environment has inconsistent deployment fields: {entry['id']}"
                )
        elif entry["kind"] == "container":
            if (
                entry["execution_platform"] is None
                or entry["runtime_command"] is None
                or entry["image_reference"] is None
                or entry["image_id"] is None
                or not entry["executables"]
            ):
                raise EnvironmentRuntimeError(
                    "container Tool Environment has inconsistent deployment fields: "
                    f"{entry['id']}"
                )
        else:
            raise EnvironmentRuntimeError(
                f"remote Tool Environments are not supported: {entry['id']}"
            )
    return deployment


def _single_by_id(
    entries: Sequence[dict[str, Any]], identity: dict[str, str], label: str
) -> dict[str, Any]:
    matches = [entry for entry in entries if entry["id"] == identity["id"]]
    if len(matches) != 1:
        raise EnvironmentPreflightError(
            label,
            f"{label} '{identity['id']}' is not available in this deployment",
        )
    selected = matches[0]
    if selected["sha256"] != identity["sha256"]:
        raise EnvironmentPreflightError(
            label,
            f"{label} '{identity['id']}' does not match the pinned content identity",
        )
    return selected


def _deployment_path(serialized: str, label: str) -> Path:
    if any(character in serialized for character in ("\x00", "\r", "\n", "\t")):
        raise EnvironmentRuntimeError(f"{label} contains a forbidden character")
    path = Path(serialized)
    if not path.is_absolute():
        runtime.require_relative_path(label, serialized)
        path = runtime.project_paths.resolve_logical_path(
            serialized, repo_root=REPO_ROOT
        )
    return path


def tool_runtime_binding(tool: dict[str, Any]) -> dict[str, str] | None:
    """Validate an opaque deployment FileRef; only its adapter interprets bytes."""
    reference = tool.get('runtime_binding')
    if reference is None:
        return None
    if (not isinstance(reference, dict) or set(reference) != {'path','sha256'}
            or not isinstance(reference['sha256'], str) or len(reference['sha256']) != 64
            or any(character not in '0123456789abcdef' for character in reference['sha256'])):
        raise EnvironmentRuntimeError('Invalid Tool runtime binding FileRef')
    path = runtime.project_paths.resolve_logical_path(reference['path'], repo_root=REPO_ROOT)
    if (path.is_symlink() or not path.is_file() or any(parent.is_symlink() for parent in path.parents)
            or path.stat().st_uid != os.getuid() or path.stat().st_mode & 0o022
            or path.stat().st_nlink != 1 or not path.resolve().is_relative_to(REPO_ROOT.resolve())):
        raise EnvironmentRuntimeError('Tool runtime binding must be an owned non-symbolic regular file within project roots')
    read_document_bytes(path, expected_sha256=reference['sha256'], max_bytes=65536)
    return dict(reference)


def verify_container_identity(tool: dict[str, Any], actual_id: str) -> bytes | None:
    """Bind a runtime config ID to a pinned single-platform image manifest.

    Docker's containerd store can expose the manifest digest as .Id, whereas
    the classic store reports the configuration digest after save/load. Never
    treat a mutable tag or merely matching version strings as identity proof.
    """
    error = f"Tool Environment '{tool['id']}' does not match its immutable image identity"
    if actual_id != tool['image_id']:
        raise EnvironmentPreflightError('tool-environment', error)
    serialized = tool.get('image_manifest_path')
    if serialized is None:
        if actual_id != 'sha256:' + tool['sha256']:
            raise EnvironmentPreflightError('tool-environment', error)
        return None
    path = _deployment_path(serialized, 'image manifest')
    try:
        if path.is_symlink() or not path.is_file() or path.stat().st_size > 1024 * 1024:
            raise ValueError('image manifest must be a small regular file')
        data = path.read_bytes()
        import hashlib
        if hashlib.sha256(data).hexdigest() != tool['sha256']:
            raise ValueError('image manifest hash differs from Tool Environment pin')
        manifest = json.loads(data)
        if (manifest.get('schemaVersion') != 2 or manifest.get('mediaType') not in (
                'application/vnd.oci.image.manifest.v1+json',
                'application/vnd.docker.distribution.manifest.v2+json')):
            raise ValueError('expected a single-platform image manifest, not an index')
        config = manifest['config']
        if config.get('mediaType') not in ('application/vnd.oci.image.config.v1+json',
                                         'application/vnd.docker.container.image.v1+json'):
            raise ValueError('unexpected image configuration descriptor')
        if actual_id not in ('sha256:' + tool['sha256'], config['digest']):
            raise ValueError('runtime ID is not bound by the pinned manifest')
        return data
    except (OSError, ValueError, KeyError, TypeError, AttributeError) as exc:
        raise EnvironmentPreflightError('tool-environment', error, str(exc)) from exc


def verify_saved_image_manifest(execution_dir: Path, resolution: dict[str, Any]) -> None:
    tool = resolution['tool_environment']
    preflight = tool.get('preflight')
    if preflight is not None:
        from veriloggym._runtime import tool_preflight_cache as cache
        verified = {'verified_at': preflight['verified_at'], 'verified_versions': tool.get('verified_versions', [])}
        if (runtime.sha256_bytes(cache.encode(verified)) != preflight['verification_sha256']
                or preflight['mode'] == 'reused' and preflight['cache_key_sha256'] is None):
            raise EnvironmentRuntimeError('Saved Tool Environment preflight proof mismatch')
    reference = tool.get('image_manifest')
    if reference is None and tool.get('backend') == 'container':
        verify_container_identity({**tool, 'image_id': tool['immutable_runtime_id']}, tool['immutable_runtime_id'])
    if reference is not None:
        if tool.get('backend') != 'container':
            raise EnvironmentRuntimeError('image identity proof is only valid for a container')
        if reference['sha256'] != tool['sha256']:
            raise EnvironmentRuntimeError('saved image manifest pin differs from Tool Environment')
        runtime.require_relative_path('image manifest evidence', reference['path'])
        verify_container_identity({**tool, 'image_id': tool['immutable_runtime_id'],
            'image_manifest_path': str(execution_dir / reference['path'])}, tool['immutable_runtime_id'])


def _read_tree_manifest(path: Path) -> dict[str, dict[str, Any]]:
    if not path.is_file() or path.is_symlink():
        raise EnvironmentRuntimeError("content manifest is missing or symbolic")
    entries: dict[str, dict[str, Any]] = {}
    with path.open(encoding="utf-8", newline="") as stream:
        reader = csv.DictReader(stream, delimiter="\t", quoting=csv.QUOTE_NONE)
        if tuple(reader.fieldnames or ()) != TREE_MANIFEST_HEADER:
            raise EnvironmentRuntimeError("content manifest has an invalid header")
        for line_number, row in enumerate(reader, start=2):
            relative = row["relative_path"]
            runtime.require_relative_path(
                f"content manifest path at line {line_number}", relative
            )
            if relative in entries:
                raise EnvironmentRuntimeError(
                    f"content manifest contains a duplicate path at line {line_number}"
                )
            if row["file_type"] not in {"file", "symlink"}:
                raise EnvironmentRuntimeError(
                    f"content manifest has an invalid type at line {line_number}"
                )
            try:
                mode = int(row["mode"], 8)
                size = int(row["size_bytes"])
            except ValueError as exc:
                raise EnvironmentRuntimeError(
                    f"content manifest has invalid mode or size at line {line_number}"
                ) from exc
            if not 0 <= mode <= 0o7777 or size < 0:
                raise EnvironmentRuntimeError(
                    f"content manifest has out-of-range mode or size at line {line_number}"
                )
            if row["file_type"] == "file":
                if (
                    len(row["sha256"]) != 64
                    or any(character not in "0123456789abcdef" for character in row["sha256"])
                    or row["link_target"] != "-"
                ):
                    raise EnvironmentRuntimeError(
                        f"content manifest has invalid file identity at line {line_number}"
                    )
            elif row["sha256"] != "-" or row["link_target"] == "-":
                raise EnvironmentRuntimeError(
                    f"content manifest has invalid symlink identity at line {line_number}"
                )
            entries[relative] = {
                "file_type": row["file_type"],
                "mode": mode,
                "sha256": row["sha256"],
                "size_bytes": size,
                "link_target": row["link_target"],
            }
    if not entries:
        raise EnvironmentRuntimeError("content manifest is empty")
    return entries


def _walk_tree(root: Path) -> Iterator[tuple[str, os.DirEntry[str]]]:
    def visit(directory: Path, prefix: str) -> Iterator[tuple[str, os.DirEntry[str]]]:
        try:
            entries = sorted(os.scandir(directory), key=lambda entry: entry.name)
        except OSError as exc:
            raise EnvironmentRuntimeError("content snapshot cannot be read") from exc
        for entry in entries:
            relative = f"{prefix}/{entry.name}" if prefix else entry.name
            if entry.is_symlink():
                yield relative, entry
            elif entry.is_dir(follow_symlinks=False):
                yield from visit(Path(entry.path), relative)
            elif entry.is_file(follow_symlinks=False):
                yield relative, entry
            else:
                raise EnvironmentRuntimeError(
                    f"content snapshot contains unsupported entry type: {relative}"
                )

    yield from visit(root, "")


def verify_manifest_tree(root: Path, manifest_path: Path) -> None:
    if not root.is_dir() or root.is_symlink():
        raise EnvironmentRuntimeError("content snapshot directory is missing or symbolic")
    try:
        canonical_root = root.resolve(strict=True)
    except OSError as exc:
        raise EnvironmentRuntimeError(
            "content snapshot cannot be resolved by the deployment"
        ) from exc
    expected = _read_tree_manifest(manifest_path)
    actual_entries = dict(_walk_tree(root))
    missing = sorted(set(expected) - set(actual_entries))
    extra = sorted(set(actual_entries) - set(expected))
    if missing or extra:
        raise EnvironmentRuntimeError(
            "content snapshot file set differs from its immutable manifest"
        )
    for relative, identity in expected.items():
        entry = actual_entries[relative]
        entry_path = Path(entry.path)
        actual_mode = stat.S_IMODE(entry.stat(follow_symlinks=False).st_mode)
        if actual_mode != identity["mode"]:
            raise EnvironmentRuntimeError(
                f"content snapshot mode differs from its manifest: {relative}"
            )
        if identity["file_type"] == "symlink":
            if not entry.is_symlink() or os.readlink(entry_path) != identity["link_target"]:
                raise EnvironmentRuntimeError(
                    f"content snapshot symlink differs from its manifest: {relative}"
                )
            try:
                entry_path.resolve(strict=True).relative_to(canonical_root)
            except (OSError, ValueError) as exc:
                raise EnvironmentRuntimeError(
                    f"content snapshot symlink escapes its immutable root: {relative}"
                ) from exc
            if entry_path.lstat().st_size != identity["size_bytes"]:
                raise EnvironmentRuntimeError(
                    f"content snapshot symlink size differs from its manifest: {relative}"
                )
        else:
            if not entry.is_file(follow_symlinks=False):
                raise EnvironmentRuntimeError(
                    f"content snapshot type differs from its manifest: {relative}"
                )
            if entry.stat(follow_symlinks=False).st_size != identity["size_bytes"]:
                raise EnvironmentRuntimeError(
                    f"content snapshot size differs from its manifest: {relative}"
                )
            if runtime.sha256_file(entry_path) != identity["sha256"]:
                raise EnvironmentRuntimeError(
                    f"content snapshot hash differs from its manifest: {relative}"
                )


def _verified_version(
    check: dict[str, Any], process: subprocess.CompletedProcess[str]
) -> dict[str, Any]:
    output = (process.stdout + process.stderr).strip()
    if process.returncode != 0 or check["expected_contains"] not in output:
        raise EnvironmentPreflightError(
            "tool-environment",
            "Tool Environment failed a pinned version probe",
            output or None,
        )
    return {
        "tool_id": check["tool_id"],
        "executable": check["executable"],
        "arguments": check["arguments"],
        "expected_contains": check["expected_contains"],
        "observed_output": output,
        "observed_sha256": runtime.sha256_bytes(output.encode("utf-8")),
    }


def _tool_preflight(
    tool: dict[str, Any],
    *, cache_dir: Path | None = None, audit: dict[str, Any] | None = None,
) -> tuple[str | None, list[dict[str, Any]]]:
    started = time.perf_counter()
    verified_versions: list[dict[str, Any]] = []
    if tool["kind"] == "local":
        missing = [name for name in tool["executables"] if shutil.which(name) is None]
        if missing:
            raise EnvironmentPreflightError(
                "tool-environment",
                f"Tool Environment '{tool['id']}' is missing required executables",
            )
        with tempfile.TemporaryDirectory(prefix="tool-scratch-", dir=os.environ.get('VG_DURABLE_JOB_DIR')) as temp:
            check_environment = os.environ.copy()
            check_environment.update({"TMP": temp, "TEMP": temp, "TMPDIR": temp})
            for check in tool["version_checks"]:
                executable = shutil.which(check["executable"])
                if executable is None:
                    raise EnvironmentPreflightError(
                        "tool-environment",
                        f"Tool Environment '{tool['id']}' is missing a version probe",
                    )
                process = _probe_command(
                    [executable, *check["arguments"]],
                    env=check_environment,
                )
                try:
                    verified_versions.append(_verified_version(check, process))
                except EnvironmentPreflightError as exc:
                    raise EnvironmentPreflightError(
                        "tool-environment",
                        f"Tool Environment '{tool['id']}' failed its pinned version probe",
                        str(exc),
                    ) from exc
        return None, verified_versions

    command = tool["runtime_command"]
    if shutil.which(command) is None:
        raise EnvironmentPreflightError(
            "tool-environment",
            f"Tool Environment '{tool['id']}' is missing its container runtime",
        )
    process = _probe_command(
        [
            command,
            "image",
            "inspect",
            "--format",
            "{{.Id}}\t{{.Os}}/{{.Architecture}}",
            tool["image_reference"],
        ],
    )
    identity_fields = process.stdout.strip().split("\t")
    if (
        process.returncode != 0
        or len(identity_fields) != 2
        or not identity_fields[0].startswith("sha256:")
    ):
        raise EnvironmentPreflightError(
            "tool-environment",
            f"Tool Environment '{tool['id']}' is not available to the container runtime",
            process.stderr.strip() or None,
        )
    actual_id, actual_platform = identity_fields
    verify_container_identity(tool, actual_id)
    if actual_platform != tool["execution_platform"]:
        raise EnvironmentPreflightError(
            "tool-environment",
            f"Tool Environment '{tool['id']}' does not match its pinned execution platform",
        )

    from veriloggym._runtime import tool_preflight_cache as cache
    backend = cache.local_docker_identity(command) if cache_dir is not None else None
    if backend is not None:
        binding = {'backend': backend, 'tool_id': tool['id'], 'tool_sha256': tool['sha256'],
                   'image_id': actual_id, 'platform': actual_platform,
                   'executables': tool['executables'], 'version_checks': tool['version_checks'],
                   'implementation': [runtime.sha256_file(Path(__file__)),
                                      runtime.sha256_file(Path(cache.__file__))]}
        def validate(versions):
            if not isinstance(versions, list) or len(versions) != len(tool['version_checks']):
                raise ValueError('Cached version check count differs')
            for check, result in zip(tool['version_checks'], versions):
                if (not isinstance(result, dict) or set(result) != {*check, 'observed_output', 'observed_sha256'}
                        or any(result.get(k) != v for k, v in check.items())
                        or not isinstance(result['observed_output'], str)
                        or check['expected_contains'] not in result['observed_output']
                        or runtime.sha256_bytes(result['observed_output'].encode()) != result['observed_sha256']):
                    raise ValueError('Cached version check differs')
        try:
            verified_versions, receipt = cache.resolve(cache_dir, binding,
                lambda: _container_version_probes(tool, actual_id), validate,
                still_current=lambda: cache.local_docker_identity(command) == backend)
        except (cache.CacheError, OSError) as exc:
            raise EnvironmentPreflightError('tool-environment',
                'Tool Environment preflight cache could not be verified', str(exc)) from exc
    else:
        verified_versions = _container_version_probes(tool, actual_id)
        result = {'verified_at': cache.timestamp(), 'verified_versions': verified_versions}
        receipt = {'mode': 'executed', 'cache_key_sha256': None,
                   'verification_sha256': runtime.sha256_bytes(cache.encode(result)),
                   'verified_at': result['verified_at'], 'checked_at': cache.timestamp()}
    if audit is not None:
        audit.update(receipt, identity_check='fresh', elapsed_seconds=time.perf_counter() - started)
    return actual_id, verified_versions


def _container_version_probes(tool: dict[str, Any], actual_id: str) -> list[dict[str, Any]]:
    """Probe only image contents: no candidate, source or prepared mounts."""
    command = tool['runtime_command']
    verified_versions = []
    def container():
        name = 'vg-preflight-' + os.urandom(12).hex()
        label = durable_process.register_container(name, executable=command, context='default')
        return [command, 'run', '--name', name, *(['--label', label] if label else []),
                '--rm', '--pull', 'never', '--network', 'none',
                '--platform', tool['execution_platform'], actual_id]
    commands = _probe_command(
        [
            *container(),
            "sh",
            "-c",
            'for tool_name do command -v "$tool_name" >/dev/null || exit 127; done',
            "sh",
            *tool["executables"],
        ],
    )
    if commands.returncode != 0:
        raise EnvironmentPreflightError(
            "tool-environment",
            f"Tool Environment '{tool['id']}' is missing required EDA executables",
            commands.stderr.strip() or None,
        )
    for check in tool["version_checks"]:
        process = _probe_command(
            [
                *container(),
                check["executable"],
                *check["arguments"],
            ],
        )
        try:
            verified_versions.append(_verified_version(check, process))
        except EnvironmentPreflightError as exc:
            raise EnvironmentPreflightError(
                "tool-environment",
                f"Tool Environment '{tool['id']}' failed its pinned version probe",
                str(exc),
            ) from exc
    return verified_versions


def _probe_command(command, *, env=None):
    """Bounded output files, never an unbounded PIPE in the supervised child."""
    with tempfile.TemporaryFile(dir=os.environ.get('VG_DURABLE_JOB_DIR')) as out, \
            tempfile.TemporaryFile(dir=os.environ.get('VG_DURABLE_JOB_DIR')) as err:
        process = subprocess.run(command, env=env, stdout=out, stderr=err, check=False)
        values = []
        for stream in (out, err):
            stream.seek(0)
            data = stream.read(1024 * 1024 + 1)
            if len(data) >= 1024 * 1024:
                raise EnvironmentPreflightError('tool-environment', 'Tool Environment probe output exceeded its limit')
            values.append(data.decode('utf-8', errors='replace'))
        return subprocess.CompletedProcess(command, process.returncode, *values)


def _probe_tool(input_path: Path) -> None:
    """Private durable-process entry; all containers belong to this job."""
    import resource
    resource.setrlimit(resource.RLIMIT_FSIZE, (1024 * 1024, 1024 * 1024))
    request = durable_process.read(input_path)
    audit = {}
    try:
        if request['tool']['kind'] == 'container':
            current = _probe_command([request['tool']['runtime_command'], 'context', 'show'])
            if current.returncode != 0 or current.stdout.strip() != 'default':
                raise EnvironmentPreflightError('tool-environment',
                    'Tool preflight requires the default local Docker context; selectors are not declared by this deployment')
            os.environ['DOCKER_CONTEXT'] = 'default'
        identity, versions = _tool_preflight(request['tool'],
            cache_dir=Path(request['cache_dir']), audit=audit)
        result = {'identity': identity, 'versions': versions, 'audit': audit}
    except EnvironmentPreflightError as exc:
        result = {'error': {'check': exc.check, 'text': exc.public_text, 'private_error': str(exc)}}
    durable_process.write(input_path.parent / 'result.json', result)


def _supervised_tool_preflight(tool, directory, cache_dir, *, cancel_file=None):
    if tool['kind'] == 'container' and any(os.environ.get(key) for key in
            ('DOCKER_HOST', 'DOCKER_CONTEXT', 'DOCKER_CONFIG', 'DOCKER_TLS', 'DOCKER_TLS_VERIFY', 'DOCKER_CERT_PATH')):
        raise EnvironmentPreflightError('tool-environment',
            'Ambient Docker selectors are not supported by this deployment; refusing to change the selected daemon')
    root = directory / '.state/tool-preflight'
    root.mkdir(parents=True, exist_ok=True)
    # A fresh read-only identity check is not an EDA replay. Settle abandoned
    # probes before issuing one; a completed receipt is NOT a preflight cache.
    with durable_process.lock(root / 'probe.lock'):
        for path in root.glob('*/request.json'):
            if not durable_process.resources_settled(path.parent):
                durable_process.cancel(path.parent)
                durable_process.wait(path.parent)
                if not durable_process.resources_settled(path.parent):
                    raise EnvironmentPreflightError('tool-environment', 'Previous Tool Environment probe cleanup is incomplete')
        job = Path(tempfile.mkdtemp(prefix='probe-', dir=root))
        input_path = job / 'input.json'
        durable_process.write(input_path, {'tool': tool, 'cache_dir': str(cache_dir)})
        output = job / 'result.json'
        receipt = durable_process.run(job,
            [str(Path(__file__).absolute()), 'probe-tool', str(input_path)], cwd=REPO_ROOT,
            environment=minimal_environment(), stdout=job / 'stdout.log', stderr=job / 'stderr.log',
            timeout=tool.get('preflight_timeout_seconds', 60), cancel_file=cancel_file,
            outputs=(output,), resource_limits={'log_bytes': 1024 * 1024})
        if receipt['status'] != 'exited' or receipt['exit_code'] != 0 or not durable_process.resources_settled(job):
            raise EnvironmentPreflightError('tool-environment',
                f"Tool Environment preflight did not complete reliably ({receipt['status']})",
                receipt.get('text'))
        result = durable_process.read(output)
        if 'error' in result:
            error = result['error']
            raise EnvironmentPreflightError(error['check'], error['text'], error['private_error'])
        return result['identity'], result['versions'], result['audit']


def resolve_resources(
    record: runtime.RecordContext,
    execution_dir: Path,
    resolved_configuration: dict[str, Any],
    deployment_path: Path,
    *,
    perform_tool_preflight: bool = True,
    cancel_file: Path | None = None,
) -> ResolvedResources:
    deployment = _load_deployment(deployment_path)
    provider = resolved_configuration["provider"]
    tool = _single_by_id(
        deployment["tool_environments"],
        provider["tool_environment"],
        "tool-environment",
    )
    if tool["provider_id"] != provider["provider_id"] or tool["kind"] != provider["kind"]:
        raise EnvironmentPreflightError(
            "provider",
            "the deployment Provider does not match the resolved Configuration",
        )
    preflight_audit: dict[str, Any] = {}
    if perform_tool_preflight:
        try:
            immutable_runtime_id, verified_versions, preflight_audit = _supervised_tool_preflight(
                tool, execution_dir, record.workspace.work_dir.parent / '.tool-preflight-cache',
                cancel_file=cancel_file)
        except (durable_process.ProcessError, OSError) as exc:
            raise EnvironmentPreflightError('tool-environment',
                'Tool Environment preflight supervision failed', str(exc)) from exc
    else:
        immutable_runtime_id, verified_versions = None, []

    design_root = record.workspace.assets_dir
    design_manifest = record.workspace.assets_manifest
    design_identity = resolved_configuration["design_snapshot"]
    if not design_manifest.is_file() or design_manifest.is_symlink():
        raise EnvironmentPreflightError(
            "design-snapshot",
            f"Design Snapshot '{design_identity['id']}' has no immutable manifest",
        )
    if runtime.sha256_file(design_manifest) != design_identity["sha256"]:
        raise EnvironmentPreflightError(
            "design-snapshot",
            f"Design Snapshot '{design_identity['id']}' does not match its manifest identity",
        )
    try:
        verify_manifest_tree(design_root, design_manifest)
    except EnvironmentRuntimeError as exc:
        raise EnvironmentPreflightError(
            "design-snapshot",
            f"Design Snapshot '{design_identity['id']}' failed immutable-content verification",
            str(exc),
        ) from exc

    prepared_identity = provider["prepared_environment"]
    prepared: dict[str, Any] | None = None
    prepared_root: Path | None = None
    prepared_manifest: Path | None = None
    if prepared_identity is not None:
        prepared = _single_by_id(
            deployment["prepared_environments"],
            prepared_identity,
            "prepared-environment",
        )
        if prepared["provider_id"] != provider["provider_id"]:
            raise EnvironmentPreflightError(
                "prepared-environment",
                "the Prepared Environment belongs to a different Provider",
            )
        prepared_root = _deployment_path(
            prepared["directory_path"], "Prepared Environment directory_path"
        )
        prepared_manifest = _deployment_path(
            prepared["manifest_path"], "Prepared Environment manifest_path"
        )
        if not prepared_manifest.is_file() or prepared_manifest.is_symlink():
            raise EnvironmentPreflightError(
                "prepared-environment",
                f"Prepared Environment '{prepared['id']}' has no immutable manifest",
            )
        if runtime.sha256_file(prepared_manifest) != prepared["sha256"]:
            raise EnvironmentPreflightError(
                "prepared-environment",
                f"Prepared Environment '{prepared['id']}' manifest identity is invalid",
            )
        try:
            verify_manifest_tree(prepared_root, prepared_manifest)
        except EnvironmentRuntimeError as exc:
            raise EnvironmentPreflightError(
                "prepared-environment",
                f"Prepared Environment '{prepared['id']}' is unavailable or invalid",
                str(exc),
            ) from exc
        for export in prepared["exports"]:
            export_path = prepared_root / export["relative_path"]
            try:
                export_path.resolve(strict=True).relative_to(prepared_root.resolve(strict=True))
            except (OSError, ValueError) as exc:
                raise EnvironmentPreflightError(
                    "prepared-environment",
                    f"Prepared Environment '{prepared['id']}' has an invalid export",
                ) from exc

    return ResolvedResources(
        deployment=deployment,
        tool=tool,
        prepared=prepared,
        design_root=design_root,
        design_manifest=design_manifest,
        prepared_root=prepared_root,
        prepared_manifest=prepared_manifest,
        immutable_runtime_id=immutable_runtime_id,
        verified_versions=verified_versions,
        tool_preflight=preflight_audit or None,
    )


def _candidate_rows(record: runtime.RecordContext) -> list[dict[str, Any]]:
    instance = runtime.load_document(record.workspace.instance_dir / "instance.yaml", "instance")
    validate_candidate_bindings(instance['candidate_contract']['files'])
    return sorted(
        instance["candidate_contract"]["files"], key=lambda row: row["destination_path"]
    )


def _definition_asset_roots(record: runtime.RecordContext) -> list[tuple[str, Path]]:
    """Return optional definition overlays from broadest to most specific.

    The immutable Design Snapshot is copied first.  Subdesign, Task, and
    Instance assets are definition-owned compatibility overlays, not model
    candidates, and therefore must be present before candidate files are
    applied last.
    """

    instance_dir = record.workspace.instance_dir
    return [
        ("subdesign", instance_dir.parents[3] / "assets"),
        ("task", record.workspace.task_dir / "assets"),
        ("instance", instance_dir / "assets"),
    ]


def _assert_no_symlink_parent(root: Path, destination: Path) -> None:
    relative = destination.relative_to(root)
    current = root
    for part in relative.parts[:-1]:
        current /= part
        if current.is_symlink():
            raise EnvironmentRuntimeError(
                f"candidate destination traverses a source symlink: {relative.as_posix()}"
            )
        if current.exists() and not current.is_dir():
            raise EnvironmentRuntimeError(
                f"candidate destination parent is not a directory: {relative.as_posix()}"
            )


def _apply_candidate_tree(record: runtime.RecordContext, source: Path,
                          mapping: dict[str, Any]) -> list[dict[str, Any]]:
    candidate_root, _ = candidate_scope(mapping['candidate_path'])
    destination_root, _ = candidate_scope(mapping['destination_path'])
    candidate = record.runfiles_dir / candidate_root
    _assert_no_symlink_parent(record.runfiles_dir, candidate)
    if candidate.is_symlink():
        raise EnvironmentRuntimeError(f'candidate tree root is symbolic: {candidate_root}')
    if not candidate.exists() and not mapping['required']:
        return []
    try:
        files = sorted(candidate_regular_paths(candidate))
    except ValueError as exc:
        raise EnvironmentRuntimeError(str(exc)) from exc
    if mapping['required'] and not files:
        raise EnvironmentRuntimeError(f'required candidate tree is empty: {candidate_root}')
    destination = source / destination_root
    _assert_no_symlink_parent(source, destination)
    if destination.is_symlink() or destination.exists() and not destination.is_dir():
        raise EnvironmentRuntimeError(f'candidate tree destination is not a regular directory: {destination_root}')
    if destination.exists():
        shutil.rmtree(destination)
    destination.parent.mkdir(parents=True, exist_ok=True)
    shutil.copytree(candidate, destination, copy_function=shutil.copy2)
    # Sealed candidates are read-only; only this Execution copy becomes writable.
    destination.chmod(stat.S_IMODE(destination.stat().st_mode) | stat.S_IWUSR | stat.S_IXUSR)
    for path in runtime._candidate_tree_paths(destination):
        path.chmod(stat.S_IMODE(path.stat().st_mode) | stat.S_IWUSR |
                   (stat.S_IXUSR if path.is_dir() else 0))
    overlays = [{
        'entry_kind': 'candidate-tree-replacement', 'source_id': candidate_root,
        'destination_path': destination_root,
        'sha256': runtime.sha256_chunks(runtime._candidate_state_manifest_chunks(candidate)),
        'size_bytes': sum((candidate / relative).stat().st_size for relative in files),
    }]
    for relative in files:
        overlays.append({
            'entry_kind': 'candidate-file', 'source_id': f'{candidate_root}/{relative}',
            'destination_path': f'{destination_root}/{relative}',
            'sha256': runtime.sha256_file(candidate / relative),
            'size_bytes': (candidate / relative).stat().st_size,
        })
    return overlays


def _apply_definition_assets(
    source: Path,
    roots: Sequence[tuple[str, Path]],
) -> list[dict[str, Any]]:
    overlays: list[dict[str, Any]] = []
    canonical_source = source.resolve(strict=True)
    for scope, root in roots:
        if not root.exists():
            continue
        if not root.is_dir() or root.is_symlink():
            raise EnvironmentRuntimeError(
                f"{scope} asset root is not a regular directory"
            )
        for relative, entry in _walk_tree(root):
            runtime.require_relative_path(f"{scope} asset path", relative)
            source_path = Path(entry.path)
            destination = source / relative
            _assert_no_symlink_parent(source, destination)
            destination.parent.mkdir(parents=True, exist_ok=True)
            if destination.is_symlink() or destination.is_file():
                destination.unlink()
            elif destination.exists():
                raise EnvironmentRuntimeError(
                    f"{scope} asset cannot replace a source directory: {relative}"
                )

            if entry.is_symlink():
                link_target = os.readlink(source_path)
                if os.path.isabs(link_target):
                    raise EnvironmentRuntimeError(
                        f"{scope} asset contains an absolute symlink: {relative}"
                    )
                destination.symlink_to(link_target)
                try:
                    destination.resolve(strict=True).relative_to(canonical_source)
                except (OSError, ValueError) as exc:
                    destination.unlink(missing_ok=True)
                    raise EnvironmentRuntimeError(
                        f"{scope} asset symlink escapes the Execution source: {relative}"
                    ) from exc
                digest = "-"
                size_bytes = destination.lstat().st_size
            else:
                shutil.copy2(source_path, destination)
                digest = runtime.sha256_file(destination)
                size_bytes = destination.stat().st_size
            overlays.append(
                {
                    "entry_kind": "definition-asset",
                    "source_id": f"{scope}-assets:{relative}",
                    "destination_path": relative,
                    "sha256": digest,
                    "size_bytes": size_bytes,
                }
            )
    return overlays


def _materialization_manifest(
    resolved_configuration: dict[str, Any],
    candidate_state_sha256: str,
    overlays: Sequence[dict[str, Any]],
) -> bytes:
    lines = ["\t".join(MATERIALIZATION_HEADER) + "\n"]
    design = resolved_configuration["design_snapshot"]
    lines.append(
        f"design-snapshot\t{design['id']}\t.\t{design['sha256']}\t-\n"
    )
    lines.append(
        f"candidate-state\trecord-runfiles\t.\t{candidate_state_sha256}\t-\n"
    )
    for overlay in overlays:
        lines.append(
            f"{overlay['entry_kind']}\t"
            f"{overlay['source_id']}\t{overlay['destination_path']}\t"
            f"{overlay['sha256']}\t{overlay['size_bytes']}\n"
        )
    return "".join(lines).encode("utf-8")


def _copy_execution_workspace(
    record: runtime.RecordContext,
    execution_dir: Path,
    resolved_configuration: dict[str, Any],
    resources: ResolvedResources,
) -> tuple[str, list[dict[str, Any]]]:
    worktree = execution_dir / "worktree"
    if worktree.is_symlink():
        raise EnvironmentRuntimeError("Execution Workspace root is symbolic")
    if worktree.exists() and any(worktree.iterdir()):
        raise EnvironmentRuntimeError(
            "Execution Workspace is not empty before materialization"
        )
    temporary = execution_dir / f".worktree.{os.urandom(4).hex()}.tmp"
    if temporary.exists():
        raise EnvironmentRuntimeError("temporary Execution Workspace collision")
    overlays: list[dict[str, Any]] = []
    try:
        source = temporary / "source"
        shutil.copytree(
            resources.design_root,
            source,
            symlinks=True,
            copy_function=shutil.copy2,
        )
        overlays.extend(
            _apply_definition_assets(source, _definition_asset_roots(record))
        )
        for mapping in _candidate_rows(record):
            if candidate_scope(mapping['candidate_path'])[1]:
                overlays.extend(_apply_candidate_tree(record, source, mapping))
                continue
            candidate = record.runfiles_dir / mapping["candidate_path"]
            if not candidate.exists() and not mapping["required"]:
                continue
            destination = source / mapping["destination_path"]
            _assert_no_symlink_parent(source, destination)
            if destination.is_symlink() or not destination.is_file():
                raise EnvironmentRuntimeError(
                    f"candidate destination is not a regular source file: {mapping['destination_path']}"
                )
            shutil.copy2(candidate, destination)
            os.chmod(destination, stat.S_IMODE(candidate.stat().st_mode) | stat.S_IWUSR)
            overlays.append(
                {
                    "entry_kind": "candidate-file",
                    "source_id": mapping["candidate_path"],
                    "destination_path": mapping["destination_path"],
                    "sha256": runtime.sha256_file(candidate),
                    "size_bytes": candidate.stat().st_size,
                }
            )
        runtime_root = temporary / "runtime"
        for name in (
            "home",
            "xdg-cache",
            "xdg-config",
            "cache",
            "build",
            "tmp",
        ):
            path = runtime_root / name
            path.mkdir(parents=True, mode=0o700)
            os.chmod(path, 0o700)
        if worktree.exists():
            worktree.rmdir()
        os.replace(temporary, worktree)
        runtime._fsync_directory(execution_dir)
    finally:
        if temporary.exists():
            shutil.rmtree(temporary)

    manifest = _materialization_manifest(
        resolved_configuration,
        record.metadata["candidate_state_sha256"],
        overlays,
    )
    runtime.atomic_write_bytes(execution_dir / "materialization-manifest.tsv", manifest)
    return runtime.sha256_bytes(manifest), overlays


def _preflight_document(
    execution_id: str,
    status: str,
    checks: list[dict[str, str]],
    text: str,
    verified_environment: dict[str, Any] | None = None,
) -> dict[str, Any]:
    return {
        "schema_version": 1,
        "execution_id": execution_id,
        "status": status,
        "failure_kind": "infrastructure_error" if status == "failed" else None,
        "text": text,
        "checks": checks,
        "created_at": runtime.utc_now(),
        **({'verified_environment': verified_environment} if verified_environment is not None else {}),
    }


def _write_preflight(
    execution_dir: Path,
    document: dict[str, Any],
) -> tuple[str, str]:
    relative = "evidence/environment-preflight.yaml"
    digest = runtime.atomic_write_yaml(
        execution_dir / relative, document, "environment-preflight"
    )
    return relative, digest


def environment_identity(operation: str, environment: dict[str, Any]) -> dict[str, Any]:
    """Small Qualification projection; never claims worktree materialization."""
    return {
        'operation': operation,
        'provider_identity_sha256': environment['provider']['provider_identity_sha256'],
        'tool_environment': {k: environment['tool_environment'][k] for k in ('id', 'sha256')},
        'prepared_environment': None if environment['prepared_environment'] is None else
            {k: environment['prepared_environment'][k] for k in ('id', 'sha256')},
    }


def verified_environment_identity(execution_dir: Path, execution: dict[str, Any]) -> dict[str, Any]:
    """Read verified facts even when subsequent worktree preparation failed.

    No tool is launched here. A declared Configuration alone is not proof of
    the actual environment. Failed preflight facts must be bound by terminal
    Operation Feedback, and all identity checks must have succeeded.
    """
    def load(reference, schema):
        path = execution_dir / reference['path']
        if path.is_symlink():
            raise EnvironmentRuntimeError('Environment evidence is missing or changed')
        return runtime.load_document(path, schema, expected_sha256=reference['sha256'])

    reference = execution.get('environment_resolution')
    if reference is not None:
        document = load(reference, 'environment-resolution')
        if document['execution_id'] != execution['execution_id']:
            raise EnvironmentRuntimeError('Environment evidence Execution ID mismatch')
        return environment_identity(execution['operation'], document)
    if execution['status'] != 'failed' or execution['failure_kind'] != 'infrastructure_error':
        raise EnvironmentRuntimeError('Execution has no verified environment')
    feedback = load(execution['feedback'], 'operation-feedback')
    if feedback['execution_id'] != execution['execution_id']:
        raise EnvironmentRuntimeError('Preflight Feedback Execution ID mismatch')
    references = [ref for ref in feedback['evidence'] if ref['id'] == 'environment-preflight']
    if len(references) != 1:
        raise EnvironmentRuntimeError('Execution has no bound environment preflight evidence')
    document = load(references[0], 'environment-preflight')
    checks = document['checks']
    required = {'provider', 'tool-environment', 'design-snapshot', 'prepared-environment'}
    if (document['execution_id'] != execution['execution_id'] or document['status'] != 'failed'
            or required - {c['check'] for c in checks if c['status'] == 'passed'}
            or any(c['check'] in required and c['status'] != 'passed' for c in checks)
            or 'verified_environment' not in document):
        raise EnvironmentRuntimeError('Environment identity was not verified before startup failure')
    identity = document['verified_environment']
    if identity['operation'] != execution['operation']:
        raise EnvironmentRuntimeError('Preflight Operation mismatch')
    return identity


def _record_preflight_failure(execution_dir: Path, execution_id: str, exc: Exception, checks) -> str:
    """Retain the private cause; only bounded exception/errno facts are public."""
    from veriloggym._runtime import durable_process
    facts = {'schema_version': 1, 'execution_id': execution_id,
             'exception_type': type(exc).__name__, 'errno': getattr(exc, 'errno', None),
             'last_finished_check': next((c['check'] for c in reversed(checks) if c['status'] == 'passed'), None),
             'private_error': str(exc), 'created_at': runtime.utc_now()}
    try:
        durable_process.write(execution_dir / '.state/environment-failure.json', facts)
    except OSError:
        # Preserve the original error if the failing disk cannot save the
        # private detail. The terminalization caller still must persist Feedback.
        pass
    error_number = facts['errno']
    error_text = (f'{error_number} ({os.strerror(error_number)})'
                  if type(error_number) is int else 'unknown')
    return (f" Exception={facts['exception_type']}; errno={error_text}; "
            f"last finished check={facts['last_finished_check'] or 'unknown'}.")


def _environment_resolution(
    execution_id: str,
    resolved_configuration: dict[str, Any],
    resources: ResolvedResources,
    candidate_state_sha256: str,
    materialization_sha256: str,
) -> dict[str, Any]:
    provider = resolved_configuration["provider"]
    prepared_resolution: dict[str, Any] | None = None
    if resources.prepared is not None:
        prepared_resolution = {
            "id": resources.prepared["id"],
            "sha256": resources.prepared["sha256"],
            "backend": "directory",
            "manifest_sha256": resources.prepared["sha256"],
            "exports": resources.prepared["exports"],
        }
    return {
        "schema_version": 1,
        "execution_id": execution_id,
        "deployment_id": resources.deployment["deployment_id"],
        "provider": {
            "kind": provider["kind"],
            "provider_id": provider["provider_id"],
            "provider_identity_sha256": provider["provider_identity_sha256"],
        },
        "tool_environment": {
            "id": resources.tool["id"],
            "sha256": resources.tool["sha256"],
            "backend": resources.tool["kind"],
            "immutable_runtime_id": resources.immutable_runtime_id,
            "execution_platform": resources.tool["execution_platform"],
            "executables": resources.tool["executables"],
            "verified_versions": resources.verified_versions,
        },
        "design_snapshot": resolved_configuration["design_snapshot"],
        "prepared_environment": prepared_resolution,
        "execution_workspace": {
            "backend": resources.deployment["workspace_backend"],
            "source_path": "worktree/source",
            "runtime_path": "worktree/runtime",
            "candidate_state_sha256": candidate_state_sha256,
            "materialization_manifest_path": "materialization-manifest.tsv",
            "materialization_manifest_sha256": materialization_sha256,
            "runtime_directories": {
                "HOME": "worktree/runtime/home",
                "XDG_CACHE_HOME": "worktree/runtime/xdg-cache",
                "XDG_CONFIG_HOME": "worktree/runtime/xdg-config",
                "CACHE_ROOT": "worktree/runtime/cache",
                "BUILD_ROOT": "worktree/runtime/build",
                "TMPDIR": "worktree/runtime/tmp",
            },
        },
        "resolved_at": runtime.utc_now(),
    }


def materialize_execution(
    work_id: str,
    record_id: str,
    execution_id: str,
    workspaces_root: Path,
    deployment_path: Path,
) -> dict[str, Any]:
    record = runtime.resolve_record(work_id, record_id, workspaces_root)
    runtime.verify_candidate(record)
    execution_dir, execution = runtime._find_execution(record, execution_id)
    if execution["status"] != "queued":
        raise EnvironmentRuntimeError("only a queued Execution can be materialized")
    lock_path = execution_dir / ".state" / "environment.lock"
    checks: list[dict[str, str]] = []
    verified_environment = None
    with runtime.file_lock(lock_path):
        execution_dir, execution = runtime._find_execution(record, execution_id)
        reference = execution.get("environment_resolution")
        if reference is not None:
            resolution_path = execution_dir / reference["path"]
            saved = runtime.load_document(resolution_path, "environment-resolution",
                                          expected_sha256=reference["sha256"])
            verify_saved_image_manifest(execution_dir, saved)
            return saved

        worktree = execution_dir / "worktree"
        if worktree.exists() and any(worktree.iterdir()):
            shutil.rmtree(worktree)
            worktree.mkdir()
        resolved_configuration = runtime.load_document(
            execution_dir / execution["resolved_configuration_path"],
            "resolved-configuration",
        )
        try:
            resources = resolve_resources(
                record,
                execution_dir,
                resolved_configuration,
                deployment_path,
                cancel_file=record.record_dir / 'executions/.state' / execution['eda_run_id'] / 'cancel.json',
            )
            checks.extend(
                [
                    {
                        "check": "provider",
                        "status": "passed",
                        "text": "Provider mapping matches the resolved Configuration",
                    },
                    {
                        "check": "tool-environment",
                        "status": "passed",
                        "text": "Tool Environment passed immutable identity preflight",
                    },
                    {
                        "check": "design-snapshot",
                        "status": "passed",
                        "text": "Design Snapshot passed immutable-content verification",
                    },
                    {
                        "check": "prepared-environment",
                        "status": "passed",
                        "text": (
                            "Prepared Environment passed immutable-content verification"
                            if resources.prepared is not None
                            else "Configuration does not require a Prepared Environment"
                        ),
                    },
                ]
            )
            verified_environment = environment_identity(execution['operation'], {
                'provider': resolved_configuration['provider'], 'tool_environment': resources.tool,
                'prepared_environment': resources.prepared})
            if not os.access(worktree, os.W_OK | os.X_OK):
                raise EnvironmentPreflightError('execution-workspace',
                    'Execution Workspace is not writable by the runtime')
            materialization_sha256, _overlays = _copy_execution_workspace(
                record,
                execution_dir,
                resolved_configuration,
                resources,
            )
            runtime.verify_candidate(record)
            if runtime.sha256_file(resources.design_manifest) != resolved_configuration[
                "design_snapshot"
            ]["sha256"]:
                raise EnvironmentPreflightError(
                    "design-snapshot",
                    "Design Snapshot identity changed during materialization",
                )
            if resources.prepared_manifest is not None and runtime.sha256_file(
                resources.prepared_manifest
            ) != resources.prepared["sha256"]:
                raise EnvironmentPreflightError(
                    "prepared-environment",
                    "Prepared Environment identity changed during materialization",
                )
            checks.append(
                {
                    "check": "execution-workspace",
                    "status": "passed",
                    "text": "independent full-copy Execution Workspace was materialized",
                }
            )
            resolution = _environment_resolution(
                execution_id,
                resolved_configuration,
                resources,
                record.metadata["candidate_state_sha256"],
                materialization_sha256,
            )
            if resources.tool.get('image_manifest_path') is not None:
                proof = verify_container_identity(resources.tool, resources.immutable_runtime_id)
                relative = 'evidence/tool-image-manifest.json'
                runtime.atomic_write_bytes(execution_dir / relative, proof)
                resolution['tool_environment']['image_manifest'] = {
                    'id': 'tool-image-manifest', 'path': relative, 'sha256': resources.tool['sha256']}
            if resources.tool_preflight is not None:
                resolution['tool_environment']['preflight'] = resources.tool_preflight
            resolution_sha256 = runtime.atomic_write_yaml(
                execution_dir / "execution-environment.yaml",
                resolution,
                "environment-resolution",
            )
            _write_preflight(
                execution_dir,
                _preflight_document(
                    execution_id,
                    "passed",
                    checks,
                    "Environment preflight and worktree materialization succeeded",
                ),
            )
            runtime.bind_execution_environment(record, execution_id, resolution_sha256)
            return resolution
        except EnvironmentPreflightError as exc:
            detail = _record_preflight_failure(execution_dir, execution_id, exc, checks)
            checks.append(
                {"check": exc.check, "status": "failed", "text": exc.public_text}
            )
            failed_document = _preflight_document(
                execution_id,
                "failed",
                checks,
                exc.public_text + detail,
                verified_environment,
            )
            _write_preflight(execution_dir, failed_document)
            raise
        except (EnvironmentRuntimeError, OSError, shutil.Error) as exc:
            public_text = "Execution Workspace materialization failed before EDA started"
            public_text += _record_preflight_failure(execution_dir, execution_id, exc, checks)
            checks.append(
                {
                    "check": "execution-workspace",
                    "status": "failed",
                    "text": public_text,
                }
            )
            _write_preflight(
                execution_dir,
                _preflight_document(
                    execution_id,
                    "failed",
                    checks,
                    public_text,
                    verified_environment,
                ),
            )
            raise EnvironmentPreflightError(
                "execution-workspace", public_text, str(exc)
            ) from exc


def _retention_for_execution(
    record: runtime.RecordContext, execution: dict[str, Any]
) -> dict[str, bool]:
    events = runtime._run_events(record, execution["eda_run_id"])
    request = events[0]
    relative = request["retention_policy_path"]
    expected_hash = request["retention_policy_sha256"]
    if relative is None or expected_hash is None:
        raise EnvironmentRuntimeError("EDA Run has no retention policy")
    path = record.record_dir / relative
    return runtime.load_document(path, "retention-policy", expected_sha256=expected_hash)["policy"]


def _keep_build_for_operation(operation: str, policy: dict[str, Any]) -> bool:
    """Preserve existing EDA build policies without classifying software as P&R.

    report-analysis has no EDA build directory. Declared report artifacts retain
    their own policies; an incidental runtime/build is disposable scratch.
    """
    key = {
        "rtl-simulation": "keep-simulation-build",
        "synthesis": "keep-synthesis-build",
        "implementation": "keep-implementation-build",
    }.get(operation)
    return bool(policy.get(key, False)) if key is not None else False


def cleanup_execution(
    work_id: str,
    record_id: str,
    execution_id: str,
    workspaces_root: Path,
) -> dict[str, Any]:
    record = runtime.resolve_record(work_id, record_id, workspaces_root)
    execution_dir, execution = runtime._find_execution(record, execution_id)
    terminal_with_feedback = (
        execution["status"] in {"completed", "failed"}
        and execution["feedback"] is not None
    )
    cancelled_before_eda = execution["status"] == "cancelled"
    if not terminal_with_feedback and not cancelled_before_eda:
        raise EnvironmentRuntimeError(
            "Execution Workspace cleanup requires terminal Operation Feedback or cancellation"
        )
    policy = _retention_for_execution(record, execution)
    removed: list[str] = []
    retained: list[str] = []
    with runtime.file_lock(execution_dir / ".state" / "environment.lock"):
        completed_cleanup = execution_dir / 'retention-cleanup.yaml'
        if completed_cleanup.exists():
            saved = runtime.protocol._load_document(completed_cleanup)
            if saved['execution_id'] != execution_id:
                raise EnvironmentRuntimeError('Cleanup report identity mismatch')
            return saved
        worktree = execution_dir / "worktree"

        def handle(relative: str, keep: bool) -> None:
            path = execution_dir / relative
            if keep:
                if path.exists():
                    retained.append(relative)
                return
            if path.is_symlink():
                path.unlink()
                removed.append(relative)
            elif path.is_dir():
                shutil.rmtree(path)
                removed.append(relative)
            elif path.exists():
                path.unlink()
                removed.append(relative)

        handle("worktree/source", policy.get("keep-source-tree", False))
        for name in ("home", "xdg-cache", "xdg-config", "cache", "tmp"):
            handle(f"worktree/runtime/{name}", policy.get("keep-temp-dir", False))
        keep_build = _keep_build_for_operation(execution["operation"], policy)
        handle("worktree/runtime/build", keep_build)
        # Some Task adapters expose a format-4-compatible directory envelope
        # directly below the Execution.  These paths are
        # still Execution-owned and are cleaned only after Operation Feedback
        # has been persisted, under the same Boolean policy as native runtime
        # paths.
        handle("build", keep_build)
        handle("tmp", policy.get("keep-temp-dir", False))
        handle("waves", policy.get("keep-waveform", False))
        for candidate in (worktree / "runtime", worktree):
            if candidate.is_dir() and not any(candidate.iterdir()):
                candidate.rmdir()

        cleanup_document = {
            "schema_version": 1,
            "execution_id": execution_id,
            "cleaned_at": runtime.utc_now(),
            "removed": sorted(removed),
            "retained": sorted(retained),
            "artifacts_deferred_to_scheduler": True,
        }
        runtime.atomic_write_bytes(
            execution_dir / "retention-cleanup.yaml",
            runtime.dump_yaml(cleanup_document),
        )
        return cleanup_document


def runtime_paths(
    work_id: str,
    record_id: str,
    execution_id: str,
    workspaces_root: Path,
    deployment_path: Path,
) -> dict[str, Any]:
    """Return ephemeral host paths for the internal scheduler; never persist them."""

    record = runtime.resolve_record(work_id, record_id, workspaces_root)
    execution_dir, execution = runtime._find_execution(record, execution_id)
    reference = execution.get("environment_resolution")
    if reference is None:
        raise EnvironmentRuntimeError("Execution Environment is not materialized")
    resolution_path = execution_dir / reference["path"]
    resolution = runtime.load_document(resolution_path, "environment-resolution",
                                       expected_sha256=reference["sha256"])
    verify_saved_image_manifest(execution_dir, resolution)
    resolved_configuration = runtime.load_document(
        execution_dir / execution["resolved_configuration_path"],
        "resolved-configuration",
    )
    resources = resolve_resources(
        record,
        execution_dir,
        resolved_configuration,
        deployment_path,
        perform_tool_preflight=False,
    )
    exports: dict[str, str] = {}
    if resources.prepared is not None:
        for export in resources.prepared["exports"]:
            exports[export["name"]] = str(
                resources.prepared_root / export["relative_path"]
            )
    runtime_directories = {
        name: str(execution_dir / relative)
        for name, relative in resolution["execution_workspace"]
        .get("runtime_directories", {})
        .items()
    }
    return {
        "execution_dir": str(execution_dir),
        "source_dir": str(execution_dir / resolution["execution_workspace"]["source_path"]),
        "runtime_dir": str(execution_dir / resolution["execution_workspace"]["runtime_path"]),
        "prepared_exports": exports,
        "container_image_id": resolution["tool_environment"]["immutable_runtime_id"],
        "runtime_environment": runtime_directories,
        "tool_runtime_binding": tool_runtime_binding(resources.tool),
    }


def _build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description=__doc__)
    subparsers = parser.add_subparsers(dest="command", required=True)

    def add_target(command: argparse.ArgumentParser, *, deployment: bool = False) -> None:
        command.add_argument("work_id")
        command.add_argument("record_id")
        command.add_argument("execution_id")
        command.add_argument(
            "--workspaces-root", type=Path, default=REPO_ROOT / "workspaces"
        )
        if deployment:
            command.add_argument(
                "--deployment", type=Path, default=DEFAULT_DEPLOYMENT
            )

    materialize = subparsers.add_parser("materialize")
    add_target(materialize, deployment=True)
    cleanup = subparsers.add_parser("cleanup")
    add_target(cleanup)
    paths = subparsers.add_parser("runtime-paths")
    add_target(paths, deployment=True)
    validate_deployment = subparsers.add_parser("validate-deployment")
    validate_deployment.add_argument(
        "--deployment", type=Path, default=DEFAULT_DEPLOYMENT
    )
    probe = subparsers.add_parser("probe-tool", help=argparse.SUPPRESS)
    probe.add_argument("input_path", type=Path)
    return parser


def main(argv: list[str] | None = None) -> int:
    arguments = _build_parser().parse_args(argv)
    try:
        if arguments.command == "probe-tool":
            _probe_tool(arguments.input_path)
        elif arguments.command == "validate-deployment":
            deployment = _load_deployment(arguments.deployment.resolve())
            print(deployment["deployment_id"])
        elif arguments.command == "materialize":
            from veriloggym._runtime.eda_scheduler import prepare_execution
            record = runtime.resolve_record(arguments.work_id, arguments.record_id, arguments.workspaces_root)
            directory, execution = runtime._find_execution(record, arguments.execution_id)
            resolution = prepare_execution(record, directory, execution, arguments.deployment.resolve())
            print(json.dumps(resolution, ensure_ascii=False, sort_keys=True))
        elif arguments.command == "cleanup":
            result = cleanup_execution(
                arguments.work_id,
                arguments.record_id,
                arguments.execution_id,
                arguments.workspaces_root,
            )
            print(json.dumps(result, ensure_ascii=False, sort_keys=True))
        elif arguments.command == "runtime-paths":
            result = runtime_paths(
                arguments.work_id,
                arguments.record_id,
                arguments.execution_id,
                arguments.workspaces_root,
                arguments.deployment.resolve(),
            )
            print(json.dumps(result, ensure_ascii=False, sort_keys=True))
        else:  # pragma: no cover
            raise AssertionError(arguments.command)
    except EnvironmentPreflightError as exc:
        print(exc.public_text, file=sys.stderr)
        return 3
    except (EnvironmentRuntimeError, runtime.RuntimeProtocolError, OSError) as exc:
        print(f"environment runtime error: {exc}", file=sys.stderr)
        return 2
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
