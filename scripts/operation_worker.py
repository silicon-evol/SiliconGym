#!/usr/bin/env python3
"""Run the exact Task runner/Evidence Collector/evaluator in a Configuration.

This is the production external-worker collector for the format-5 scheduler.  It
owns only dispatch, Evidence ownership enforcement, and isolation plumbing:
the runner owns EDA invocation, the optional Evidence Collector collects native
EDA output into shared Evidence, and the Task evaluator owns candidate semantics
and the authoritative ``operation-result`` document.
"""

from __future__ import annotations

try:
    from _bootstrap import register_script_module
except ModuleNotFoundError:
    from veriloggym._runtime._bootstrap import register_script_module
register_script_module(__name__, __file__)

import json
import codecs
import hashlib
import os
import sys
from decimal import Decimal, InvalidOperation
from pathlib import Path
from typing import Any

import yaml

from veriloggym._runtime import project_paths
from veriloggym._runtime import durable_process, resource_limits
from veriloggym._runtime.file_io import (sha256_file, sha256_bytes, sha256_chunks,
    atomic_write_bytes, atomic_write_chunks, iter_file_chunks, iter_tree_paths,
    read_document_bytes)
from veriloggym._runtime import runner_context
from veriloggym._runtime import validate_protocol_schema as protocol
from veriloggym._runtime.record_store import dump_yaml


class WorkerError(ValueError):
    pass


SHARED_EVIDENCE_FILES = (
    "identity.yaml",
    "stages.tsv",
    "observations.tsv",
    "diagnostics.jsonl",
)


def evidence_file_hashes(execution_dir: Path) -> dict[str, str]:
    """Hash the shared Evidence planes for an ownership boundary check."""

    evidence_dir = execution_dir / "evidence"
    result: dict[str, str] = {}
    for name in SHARED_EVIDENCE_FILES:
        path = evidence_dir / name
        if not path.is_file() or path.is_symlink():
            raise WorkerError(f"shared Evidence file is missing or symbolic: {name}")
        result[name] = sha256_file(path)
    return result


def validate_shared_evidence(execution_dir: Path, configuration: dict[str, Any]) -> dict[str, Any]:
    """Validate the shared Identity, Stage, Observation, and Diagnostic planes."""

    evidence_dir = execution_dir / "evidence"
    identity = protocol.read_document(evidence_dir / "identity.yaml", "evidence-identity")[0]
    protocol.validate_stage_table(evidence_dir / "stages.tsv")
    rows = protocol.validate_observation_table(evidence_dir / "observations.tsv")
    enforce_configuration_observation_targets(configuration, rows)
    protocol.validate_diagnostic_list(evidence_dir / "diagnostics.jsonl")
    return identity


def enforce_configuration_observation_targets(
    configuration: dict[str, Any], rows: list[dict[str, Any]]
) -> None:
    """Ensure every emitted target is an exact Configuration projection.

    The Evidence Collector may copy target metadata into its table but never
    owns the target values.  This check preserves the resolved Configuration
    as the sole authority and intentionally performs no scoring.
    """

    expected = {
        entry["observation_id"]: entry
        for entry in configuration.get("observation_targets", [])
    }
    for row in rows:
        target_text = row["target"]
        configured = expected.get(row["observation_id"])
        if target_text == "-":
            if (
                configured is not None
                and row["availability"] == "available"
                and row["value_type"] in {"integer", "number"}
            ):
                raise WorkerError(
                    "Evidence Collector omitted the configured target for "
                    + row["observation_id"]
                )
            continue
        if configured is None:
            raise WorkerError(
                "Evidence Collector emitted a target absent from the resolved "
                f"Configuration: {row['observation_id']}"
            )
        if row["target_relation"] != configured["target_relation"]:
            raise WorkerError(
                "Evidence Collector changed target_relation for "
                + row["observation_id"]
            )
        configured_unit = "-" if configured["unit"] is None else configured["unit"]
        if row["unit"] != configured_unit:
            raise WorkerError(
                "Evidence Collector changed target unit for " + row["observation_id"]
            )
        try:
            if Decimal(row["target"]) != Decimal(str(configured["target"])):
                raise WorkerError(
                    "Evidence Collector changed target value for "
                    + row["observation_id"]
                )
        except InvalidOperation as exc:  # pragma: no cover - table validator guards this
            raise WorkerError(
                "Evidence Collector emitted an invalid target for "
                + row["observation_id"]
            ) from exc


def enforce_collector_ownership(
    before_identity: dict[str, Any],
    after_identity: dict[str, Any],
    before_stage_sha256: str,
    after_stage_sha256: str,
) -> None:
    """Allow a Collector to extend fixed dimensions, but not rewrite identities.

    The worker owns the Evidence Identity, the runner owns the Stage lifecycle,
    and the Evidence Collector owns normalized Observation/Diagnostic output.  A
    Collector may add fixed comparison dimensions discovered from native reports,
    but it cannot remove or change dimensions already frozen by Configuration.
    """

    before_fixed_identity = {
        key: value for key, value in before_identity.items() if key != "fixed_dimensions"
    }
    after_fixed_identity = {
        key: value for key, value in after_identity.items() if key != "fixed_dimensions"
    }
    if before_fixed_identity != after_fixed_identity:
        raise WorkerError("Evidence Collector changed worker-owned Evidence Identity")
    for key, value in before_identity["fixed_dimensions"].items():
        if after_identity["fixed_dimensions"].get(key) != value:
            raise WorkerError(
                f"Evidence Collector removed or changed fixed Identity dimension: {key}"
            )
    if before_stage_sha256 != after_stage_sha256:
        raise WorkerError("Evidence Collector changed runner-owned Stage Evidence")


def enforce_evaluator_read_only(
    expected: dict[str, str], execution_dir: Path
) -> None:
    """Reject a Task evaluator that mutates Collector-published shared Evidence."""

    actual = evidence_file_hashes(execution_dir)
    changed = sorted(name for name in SHARED_EVIDENCE_FILES if actual[name] != expected[name])
    if changed:
        raise WorkerError(
            "Task evaluator changed Evidence Collector output: " + ", ".join(changed)
        )


def required_environment(name: str) -> str:
    value = os.environ.get(name)
    if not value:
        raise WorkerError(f"required environment variable is missing: {name}")
    return value


def exact_definition(repo_root: Path, reference: dict[str, str], label: str) -> Path:
    try:
        unresolved = project_paths.resolve_logical_path(
            reference["path"], repo_root=repo_root
        )
    except project_paths.ProjectPathError as exc:
        raise WorkerError(f"{label} has an unsafe path") from exc
    if unresolved.is_symlink():
        raise WorkerError(f"{label} is symbolic: {reference['path']}")
    candidate = unresolved.resolve()
    try:
        project_paths.logical_path(candidate, repo_root=repo_root)
    except project_paths.ProjectPathError as exc:
        raise WorkerError(f"{label} escapes project roots") from exc
    if not candidate.is_file():
        raise WorkerError(f"{label} is missing: {reference['path']}")
    if sha256_file(candidate) != reference["sha256"]:
        raise WorkerError(f"{label} no longer matches its resolved hash")
    if not os.access(candidate, os.X_OK):
        raise WorkerError(f"{label} is not executable: {reference['path']}")
    return candidate


def run_process(command: Path, environment: dict[str, str], cwd: Path, phase: str,
                arguments: tuple[str, ...] = ()) -> int:
    execution = Path(environment['VG_EXECUTION_DIR'])
    stdout, stderr = execution / f'logs/{phase}.log', execution / f'logs/{phase}-stderr.log'
    cancel = environment.get('VG_EDA_CANCEL_PATH')
    limits = json.loads(environment.get('VG_CONFIG_PARAMETERS_JSON', '{}')).get('resource_limits', {})
    command_arguments = [str(command), *arguments]
    if phase != 'runner' and any(key in limits for key in ('address_space_bytes', 'file_bytes', 'open_files')):
        command_arguments = resource_limits.process_arguments(command_arguments, limits)
    result = durable_process.run(execution / '.state/phases' / phase, command_arguments,
        cwd=cwd, environment=environment, stdout=stdout, stderr=stderr,
        cancel_file=Path(cancel) if cancel else None, resource_limits=limits,
        watch_paths=(execution,) if any(key in limits for key in ('workspace_bytes', 'entries', 'file_bytes')) else (),
        admission=json.loads(environment.get('VG_TOOL_ADMISSION_JSON', 'null')) if phase == 'runner' else None)
    if result['status'] != 'exited':
        raise WorkerError(f"{phase} {result['status']}: {result['text']}")
    return result['exit_code']


def legacy_evaluator_result(execution_dir: Path, configuration: dict[str, Any],
                            evaluator_exit: int) -> dict[str, Any] | None:
    """Adapt the older ``evaluator-status.tsv`` contract once.

    Several existing shell evaluators deliberately publish a task summary and
    evaluator-status table, but predate the worker-level operation-result
    envelope.  Keep that migration at the worker boundary instead of adding a
    second result writer to every Task.  A missing status/summary remains an
    error, so a silently incomplete evaluator cannot be scored.
    """
    status_path = execution_dir / 'evaluation/evaluator-status.tsv'
    if not status_path.is_file() or status_path.is_symlink():
        return None
    rows = status_path.read_text(encoding='utf-8').splitlines()
    if len(rows) != 2 or rows[0] != 'schema_version\tevaluation_status\tsummary_ref':
        return None
    fields = rows[1].split('\t')
    if len(fields) != 3 or fields[0] != 'veriloggym.evaluator-status.v1' or fields[1] != 'completed':
        return None
    summary_ref = fields[2]
    summary = execution_dir / summary_ref
    evaluation_root = (execution_dir / 'evaluation').resolve()
    if (not summary_ref.startswith('evaluation/') or summary.is_symlink()
            or not summary.is_file() or not summary.resolve().is_relative_to(evaluation_root)):
        return None
    summary_lines = summary.read_text(encoding='utf-8').splitlines()
    verdict = ''
    if len(summary_lines) >= 2:
        verdict = summary_lines[1].split('\t', 1)[0].strip().lower()
    if verdict == 'pass' or (not verdict and evaluator_exit == 0):
        status, failure_kind, score = 'completed', None, 1
    elif verdict == 'fail' or (not verdict and evaluator_exit == 1):
        status, failure_kind, score = 'completed', 'candidate_failure', 0
    else:
        status, failure_kind, score = 'failed', 'infrastructure_error', 0
    # Operation Evidence is deliberately rooted below evidence/.  Preserve a
    # worker-owned copy of the legacy evaluator receipt and summary there so
    # the scheduler can hash and publish them without exposing evaluator-local
    # paths as Evidence references.
    atomic_write_bytes(execution_dir / 'evidence/evaluator-status.tsv',
                       status_path.read_bytes(), mode=0o644, sync_directory=True)
    atomic_write_bytes(execution_dir / 'evidence/evaluation-summary.tsv',
                       summary.read_bytes(), mode=0o644, sync_directory=True)
    atomic_write_bytes(execution_dir / 'artifacts/evaluation-summary.tsv',
                       summary.read_bytes(), mode=0o644, sync_directory=True)
    artifacts = []
    declared = configuration.get('produces_artifacts', [])
    if len(declared) == 1:
        artifact_type = declared[0]
        artifacts.append({
            'artifact_id': 'evaluation-summary',
            'artifact_type': artifact_type,
            'path': 'artifacts/evaluation-summary.tsv',
            'retention_key': 'keep-compact-report',
            'artifact_class': 'compact-report',
            'producer_stage_id': None,
            'media_type': 'text/tab-separated-values',
            'format': 'tsv',
            'sensitivity': 'public',
        })
    return {
        'schema_version': 1,
        'execution_id': os.environ['VG_EXECUTION_ID'],
        'operation': configuration['operation'],
        'status': status,
        'failure_kind': failure_kind,
        'score': score,
        'score_range': configuration.get('evaluation_policy', {}).get(
            'score_range', {'minimum': 0, 'maximum': 1}),
        'text': f'Legacy evaluator verdict={verdict or "unknown"}; summary={summary_ref}',
        'artifacts': artifacts,
        'evidence': [
            {'id': 'evaluator-status', 'path': 'evidence/evaluator-status.tsv'},
            {'id': 'evaluation-summary', 'path': 'evidence/evaluation-summary.tsv'},
        ],
    }


def _replace_text_chunks(chunks, locator, token, counts):
    """Keep only a possible cross-chunk match, preserving str.replace order."""
    pending = ''
    for text in chunks:
        parts = (pending + text).split(locator)
        if len(parts) > 1:
            counts[token] += len(parts) - 1
            yield token.join(parts[:-1]) + token
        pending = parts[-1]
        boundary = max(0, len(pending) - len(locator) + 1)
        if boundary:
            yield pending[:boundary]
            pending = pending[boundary:]
    if pending:
        yield pending


def _redacted_chunks(path, replacements, counts, source_digest):
    def text_chunks():
        decoder = codecs.getincrementaldecoder('utf-8')()
        for data in iter_file_chunks(path, chunk_bytes=64 * 1024):
            source_digest.update(data)
            if b'\x00' in data:
                raise UnicodeError('output is not UTF-8 text')
            yield decoder.decode(data)
        yield decoder.decode(b'', final=True)

    chunks = text_chunks()
    for locator, token in replacements:
        chunks = _replace_text_chunks(chunks, locator, token, counts)
    for text in chunks:
        yield text.encode('utf-8')


def scrub_runtime_locators(execution_dir: Path) -> Path:
    """Tokenize deployment-local host paths in persisted text evidence.

    Tool output and commands remain complete; only transport locators are
    replaced.  Container-internal paths such as ``/vg/source`` are untouched.
    """

    transaction_path = execution_dir / '.state/redaction.json'
    if transaction_path.exists():
        return apply_redaction(execution_dir, durable_process.read(transaction_path))
    replacements: dict[str, str] = {}

    def add(value: str | None, token: str) -> None:
        if value and value.startswith("/"):
            locator = value.rstrip("/")
            if locator:
                replacements[locator] = token

    prepared = json.loads(os.environ.get("VG_PREPARED_EXPORTS_JSON", "{}"))
    postprocess = json.loads(os.environ.get('VG_POSTPROCESS_ADMISSION_JSON', 'null'))
    if postprocess is not None:
        add(postprocess['directory'], '${HOST_POSTPROCESS}')
    for name, value in prepared.items():
        add(value, f"${{PREPARED_ENV:{name}}}")
    add(os.environ.get("VG_SOURCE_DIR"), "${EXECUTION_SOURCE}")
    add(os.environ.get("VG_RUNTIME_DIR"), "${EXECUTION_RUNTIME}")
    add(os.environ.get("VG_EXECUTION_DIR"), "${EXECUTION_DIR}")
    add(
        str(Path(required_environment("VG_INSTANCE_DIR")) / "oracle"),
        "${INSTANCE_ORACLE}",
    )
    add(os.environ.get("VG_INSTANCE_DIR"), "${INSTANCE_DIR}")
    add(os.environ.get("VG_TASK_DIR"), "${TASK_DIR}")
    add(os.environ.get("VG_SUBDESIGN_DIR"), "${SUBDESIGN_DIR}")
    add(os.environ.get("VG_DESIGN_DIR"), "${DESIGN_DIR}")
    add(os.environ.get("VG_RECORD_DIR"), "${RECORD_DIR}")
    add(os.environ.get("VG_WORK_DIR"), "${WORK_DIR}")
    add(os.environ.get("VG_REPO_ROOT"), "${REPO_ROOT}")
    tools_manifest = execution_dir / "manifests" / "tools.tsv"
    if tools_manifest.is_file():
        data, _ = read_document_bytes(tools_manifest)
        for line in data.decode('utf-8').splitlines()[1:]:
            fields = line.split("\t")
            if len(fields) >= 2 and fields[0]:
                add(fields[1], f"${{HOST_TOOL:{fields[0]}}}")
    ordered = sorted(replacements.items(), key=lambda item: len(item[0]), reverse=True)
    occurrence_count = {token: 0 for _path, token in ordered}
    roots = [
        execution_dir / "commands",
        execution_dir / "logs",
        execution_dir / "manifests",
        execution_dir / "evidence",
    ]
    def candidates():
        yield execution_dir / 'run-info.txt'
        for root in roots:
            if root.is_dir():
                yield from iter_tree_paths(root)

    outputs = []
    for path in candidates():
        if not path.is_file() or path.is_symlink():
            continue
        before_digest = hashlib.sha256()
        counts = {token: 0 for _path, token in ordered}
        try:
            digest = sha256_chunks(_redacted_chunks(path, ordered, counts, before_digest))
        except UnicodeError:
            continue
        before = before_digest.hexdigest()
        if digest != before:
            def checked_chunks():
                original, transformed = hashlib.sha256(), hashlib.sha256()
                for block in _redacted_chunks(path, ordered, dict.fromkeys(counts, 0), original):
                    transformed.update(block)
                    yield block
                if original.hexdigest() != before or transformed.hexdigest() != digest:
                    raise WorkerError('Evidence/log changed during redaction staging')
            atomic_write_chunks(execution_dir / '.state/redaction-files' / digest, checked_chunks())
        for token, count in counts.items():
            occurrence_count[token] += count
        outputs.append({'path': path.relative_to(execution_dir).as_posix(),
                        'before': before, 'after': digest})

    audit = (
        "token\treplacement_count\n"
        + "".join(
            f"{token}\t{occurrence_count[token]}\n"
            for token in sorted(occurrence_count)
            if occurrence_count[token]
        )
    )
    transaction = {'files': outputs, 'audit': audit}
    durable_process.write(transaction_path, transaction)
    return apply_redaction(execution_dir, transaction)


def apply_redaction(execution_dir, transaction):
    """Resume exact precomputed edits; no recomputed counts or lost log bytes."""
    for item in transaction['files']:
        path = execution_dir / item['path']
        if path.is_symlink() or not path.resolve().is_relative_to(execution_dir.resolve()):
            raise WorkerError('Unsafe redaction checkpoint path')
        digest = sha256_file(path)
        if digest == item['after']:
            continue
        if digest != item['before']:
            raise WorkerError('Evidence/log changed during redaction recovery')
        staged = execution_dir / '.state/redaction-files' / item['after']
        if staged.is_symlink():
            raise WorkerError('Unsafe redaction checkpoint payload')
        def checked_chunks():
            digest = hashlib.sha256()
            for block in iter_file_chunks(staged):
                digest.update(block)
                yield block
            if digest.hexdigest() != item['after']:
                raise WorkerError('Redaction checkpoint payload changed')
        atomic_write_chunks(path, checked_chunks())
    evidence_path = execution_dir / 'evidence/runtime-path-redaction.tsv'
    atomic_write_bytes(evidence_path, transaction['audit'].encode())
    return evidence_path


def finalize_worker(execution_dir, configuration_path, result_path, checkpoint):
    configuration, configuration_sha256 = protocol.read_document(configuration_path)
    if checkpoint['configuration_sha256'] != configuration_sha256:
        raise WorkerError('Worker finalization Configuration changed')
    redaction = scrub_runtime_locators(execution_dir)
    validate_shared_evidence(execution_dir, configuration)
    result = checkpoint['result']
    result['evidence'] = [row for row in result['evidence'] if row['id'] != 'runtime-path-redaction']
    result['evidence'].append({'id': 'runtime-path-redaction', 'path': redaction.relative_to(execution_dir).as_posix()})
    result_bytes = dump_yaml(result)
    atomic_write_bytes(result_path, result_bytes)
    durable_process.write(execution_dir / '.state/worker-complete.json',
                         {'configuration_sha256': configuration_sha256, 'result_sha256': sha256_bytes(result_bytes)})
    # Redacted copies are reconstructible once final bytes and receipt exist.
    import shutil
    staged = execution_dir / '.state/redaction-files'
    if staged.is_dir():
        shutil.rmtree(staged)


def postprocess_phase(execution_dir, phase):
    cancel = os.environ.get('VG_EDA_CANCEL_PATH')
    return durable_process.host_phase(json.loads(os.environ.get('VG_POSTPROCESS_ADMISSION_JSON', 'null')),
        execution_dir / '.state', phase, cancel_file=Path(cancel) if cancel else None, monitored=True)


def _main() -> int:
    phase, last_finished_phase = 'initialization', None
    try:
        repo_root = Path(required_environment("VG_REPO_ROOT")).resolve()
        execution_dir = Path(required_environment("VG_EXECUTION_DIR")).resolve()
        source_dir = Path(required_environment("VG_SOURCE_DIR")).resolve()
        result_path = Path(required_environment("VG_OPERATION_RESULT_PATH")).resolve()
        configuration_path = Path(
            required_environment("VG_RESOLVED_CONFIGURATION_PATH")
        ).resolve()
        configuration, configuration_sha256 = protocol.read_document(configuration_path)
        completed = execution_dir / '.state/worker-complete.json'
        if completed.exists():
            saved = durable_process.read(completed)
            if (saved['configuration_sha256'] != configuration_sha256
                    or saved['result_sha256'] != sha256_file(result_path)):
                raise WorkerError('Completed worker checkpoint changed')
            return 0
        finalization_path = execution_dir / '.state/worker-finalization.json'
        if finalization_path.exists():
            phase = 'finalization'
            with postprocess_phase(execution_dir, 'operation-postprocess'):
                finalize_worker(execution_dir, configuration_path, result_path, durable_process.read(finalization_path))
            return 0
        runner = exact_definition(repo_root, configuration["runner"], "Task runner")
        collector = (
            exact_definition(
                repo_root,
                configuration["evidence_collector"],
                "Evidence Collector",
            )
            if "evidence_collector" in configuration
            else None
        )
        evaluator = exact_definition(
            repo_root, configuration["evaluator"], "Task evaluator"
        )
        child_environment = runner_context.prepare(
            execution_dir, configuration, configuration_sha256, dict(os.environ)
        )

        phase = 'runner'
        runner_exit = run_process(
            runner, child_environment, source_dir, 'runner'
        )
        last_finished_phase = 'runner'
        phase = 'postprocess'
        if (os.environ.get('VG_POSTPROCESS_ADMISSION_JSON', 'null') != 'null'
                and not durable_process.resources_settled(execution_dir / '.state/phases/runner')):
            raise WorkerError('Runner resources are not settled before postprocessing')
        normalized_snapshot: dict[str, str] | None = None
        with postprocess_phase(execution_dir, 'operation-postprocess'):
            (execution_dir / "exit-codes" / "runner.exit-code").write_text(
                f"{runner_exit}\n", encoding="utf-8"
            )
            post_runner_environment = dict(child_environment)
            post_runner_environment.update(
                {
                    "VG_RUNNER_EXIT_CODE": str(runner_exit),
                    "VG_RUNNER_LOG_PATH": str(execution_dir / "logs" / "runner.log"),
                    "VG_RUNNER_STDERR_LOG_PATH": str(
                        execution_dir / "logs" / "runner-stderr.log"
                    ),
                    "VG_OPERATION_RESULT_PATH": str(result_path),
                    "VG_EVIDENCE_COLLECTOR_ENABLED": "true" if collector else "false",
                }
            )
            if collector is not None:
                phase = 'evidence-collector'
                before_path = execution_dir / '.state/collector-input.json'
                if not before_path.exists():
                    durable_process.write(before_path, {
                        'identity': protocol._load_document(execution_dir / 'evidence/identity.yaml'),
                        'stage_sha256': sha256_file(execution_dir / 'evidence/stages.tsv')})
                before = durable_process.read(before_path)
                before_identity, before_stage_sha256 = before['identity'], before['stage_sha256']
                collector_environment = dict(post_runner_environment)
                collector_environment["VG_EVIDENCE_COLLECTOR_ID"] = configuration[
                    "evidence_collector"
                ]["id"]
                collector_exit = run_process(
                    collector, collector_environment, execution_dir, 'evidence-collector'
                )
                (execution_dir / "exit-codes" / "evidence-collector.exit-code").write_text(
                    f"{collector_exit}\n", encoding="utf-8"
                )
                if collector_exit != 0:
                    raise WorkerError(
                        f"Evidence Collector exited with status {collector_exit}"
                    )
                last_finished_phase = 'evidence-collector'
                after_identity = validate_shared_evidence(execution_dir, configuration)
                enforce_collector_ownership(
                    before_identity,
                    after_identity,
                    before_stage_sha256,
                    sha256_file(execution_dir / "evidence" / "stages.tsv"),
                )
                snapshot_path = execution_dir / '.state/collector-output.json'
                if snapshot_path.exists():
                    normalized_snapshot = durable_process.read(snapshot_path)
                    enforce_evaluator_read_only(normalized_snapshot, execution_dir)
                else:
                    normalized_snapshot = evidence_file_hashes(execution_dir)
                    durable_process.write(snapshot_path, normalized_snapshot)
                post_runner_environment["VG_EVIDENCE_COLLECTOR_ID"] = configuration[
                    "evidence_collector"
                ]["id"]
                post_runner_environment["VG_EVIDENCE_COLLECTOR_EXIT_CODE"] = "0"

            phase = 'evaluator'
            evaluator_environment = dict(post_runner_environment)
            evaluator_exit = run_process(
                evaluator, evaluator_environment, execution_dir, 'evaluator',
                (str(execution_dir),)
            )
            (execution_dir / "exit-codes" / "evaluator.exit-code").write_text(
                f"{evaluator_exit}\n", encoding="utf-8"
            )
            if normalized_snapshot is not None:
                enforce_evaluator_read_only(normalized_snapshot, execution_dir)
            last_finished_phase = 'evaluator'
            if not result_path.is_file() or result_path.is_symlink():
                result = legacy_evaluator_result(execution_dir, configuration, evaluator_exit)
                if result is None:
                    raise WorkerError("Task evaluator did not publish operation-result")
                atomic_write_bytes(result_path, dump_yaml(result),
                                   mode=0o644, sync_directory=True)

            result = protocol._load_document(result_path)
            if not isinstance(result, dict) or not isinstance(result.get("evidence"), list):
                raise WorkerError("Task evaluator published an invalid operation-result envelope")
            protocol.validate_document('operation-result', result)
            phase = 'finalization'
            checkpoint = {'configuration_sha256': configuration_sha256, 'result': result}
            durable_process.write(finalization_path, checkpoint)
            finalize_worker(execution_dir, configuration_path, result_path, checkpoint)

        print(
            f"operation={configuration['operation']} runner_exit_code={runner_exit} "
            "evaluator_result=published"
        )
        return 0
    except (
        durable_process.ProcessError,
        WorkerError,
        OSError,
        ValueError,
        KeyError,
        TypeError,
        yaml.YAMLError,
        protocol.ProtocolValidationError,
    ) as exc:
        # Keep the exact exception private, even if large logs are disabled.
        # Public propagation uses phase/status fields, not arbitrary traceback
        # or oracle contents. A failure to write this summary must not hide the
        # original worker failure; the scheduler retains its own receipt.
        try:
            directory = Path(required_environment('VG_EXECUTION_DIR'))
            durable_process.write(directory / '.state/worker-failure.json', {
                'schema_version': 1, 'execution_id': required_environment('VG_EXECUTION_ID'),
                'phase': phase, 'last_finished_phase': last_finished_phase,
                'exception_type': type(exc).__name__, 'private_error': str(exc),
                'created_at': durable_process.now()})
        except (OSError, ValueError, KeyError):
            pass
        print(f"Operation worker error: {exc}", file=sys.stderr)
        return 2


def main() -> int:
    execution = Path(required_environment('VG_EXECUTION_DIR'))
    (execution / '.state').mkdir(exist_ok=True)
    with durable_process.lock(execution / '.state/worker-flow.lock'):
        return _main()


if __name__ == "__main__":
    raise SystemExit(main())
