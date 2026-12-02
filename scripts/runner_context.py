"""Prepare the task-facing inputs of one Operation, before any phase starts.

The worker owns phase dispatch and Evidence ownership. This module projects one
verified Environment resolution into runner variables and initial files.
Tool- and data-pack-specific projections belong to their runners.
"""
from __future__ import annotations

import json
from pathlib import Path
from typing import Any

from veriloggym._runtime import design_snapshots, durable_process, instance_definition
from veriloggym._runtime import validate_protocol_schema as protocol
from veriloggym._runtime.definition_files import candidate_map_text
from veriloggym._runtime.file_io import atomic_write_bytes
from veriloggym._runtime.record_store import dump_yaml


def _required(environment: dict[str, str], name: str) -> str:
    value = environment.get(name)
    if not value:
        raise ValueError(f"required environment variable is missing: {name}")
    return value


def _path(execution_dir: Path, relative: str) -> Path:
    protocol._validate_relative_path(relative, 'runner input')
    path = execution_dir
    for part in Path(relative).parts:
        path = path / part
        if path.is_symlink():
            raise ValueError(f"symbolic runner input: {relative}")
    return path



def _read(execution_dir, relative):
    path = _path(execution_dir, relative)
    if not path.is_file():
        raise ValueError(f'missing or non-regular runner input: {relative}')
    return path.read_bytes()


def _resolution(execution_dir, configuration, configuration_sha256, environment):
    if Path(_required(environment, 'VG_EXECUTION_DIR')).resolve() != execution_dir.resolve():
        raise ValueError('Runner Execution directory mismatch')
    execution = protocol._load_document(_path(execution_dir, 'execution.yaml'))
    reference = execution.get('environment_resolution')
    if not isinstance(reference, dict):
        raise ValueError('Execution has no resolved Environment identity')
    resolution = protocol.read_document(_path(execution_dir, reference['path']),
        'environment-resolution', expected_sha256=reference['sha256'])[0]
    identity = _required(environment, 'VG_EXECUTION_ID')
    if execution['execution_id'] != identity or resolution['execution_id'] != identity:
        raise ValueError('Runner Environment Execution ID mismatch')
    if execution['operation'] != configuration['operation'] or execution['operation'] != _required(environment, 'VG_OPERATION'):
        raise ValueError('Runner Operation mismatch')
    if execution['configuration_sha256'] != configuration_sha256:
        raise ValueError('Runner Configuration hash mismatch')
    provider = configuration['provider']
    if resolution['provider'] != {key: provider[key] for key in ('kind', 'provider_id', 'provider_identity_sha256')}:
        raise ValueError('Runner Environment provider mismatch')
    for name in ('tool_environment', 'prepared_environment'):
        actual = resolution[name]
        identity = None if actual is None else {key: actual[key] for key in ('id', 'sha256')}
        if identity != provider[name]:
            raise ValueError(f'Runner Environment {name} mismatch')
    if resolution['design_snapshot'] != configuration['design_snapshot']:
        raise ValueError('Runner Environment Design snapshot mismatch')
    return resolution, reference['sha256']


def _parameters(configuration):
    """One projection for JSON, scalar environment variables and fixed dimensions."""
    environment, dimensions = {}, {}
    groups = (
        ('VG_PARAMETER', 'VG_CONFIG_PARAMETERS_JSON', '', configuration['parameters']),
        ('VG_EVALUATION_POLICY', 'VG_EVALUATION_POLICY_JSON', 'evaluation-policy.', configuration.get('evaluation_policy', {})),
        ('VG_OPERATING_POINT', 'VG_OPERATING_POINT_JSON', 'operating-point.', configuration.get('operating_point', {})),
    )
    for prefix, json_name, dimension_prefix, values in groups:
        environment[json_name] = json.dumps(values, sort_keys=True)
        for key, value in values.items():
            if value is None or isinstance(value, (str, int, float, bool)):
                dimensions[dimension_prefix + key] = value
            if not isinstance(value, (str, int, float, bool)):
                continue
            normalized = ''.join(character if character.isalnum() else '_' for character in key).upper()
            if not normalized:
                continue
            name = f'{prefix}_{normalized}'
            if name in environment:
                raise ValueError(f'Configuration keys collide in runner variable: {name}')
            environment[name] = str(value).lower() if isinstance(value, bool) else str(value)
    return environment, dimensions


def _initialize(execution_dir, configuration, identity, inputs, binding):
    checkpoint = _path(execution_dir, '.state/worker-initialized.json')
    if checkpoint.exists():
        if durable_process.read(checkpoint) != binding:
            raise ValueError('Worker initialization inputs changed')
        for relative, content in inputs.items():
            if _read(execution_dir, relative) != content:
                raise ValueError(f'Worker input changed after initialization: {relative}')
        return
    # Before this checkpoint no phase can have started, so interrupted setup can
    # be rebuilt. Afterwards neither phase Evidence nor runner inputs is reset.
    for relative in ('artifacts', 'commands', 'evaluation', 'evidence', 'exit-codes',
                     'logs', 'manifests', 'tmp', '.state'):
        _path(execution_dir, relative).mkdir(parents=True, exist_ok=True)
    protocol.validate_document('evidence-identity', identity)
    files = {
        **inputs,
        'evidence/identity.yaml': dump_yaml(identity),
        'evidence/stages.tsv': ('\t'.join(protocol.STAGE_TABLE_HEADER) + '\n').encode(),
        'evidence/observations.tsv': ('\t'.join(protocol.OBSERVATION_TABLE_HEADER) + '\n').encode(),
        'evidence/diagnostics.jsonl': b'',
        'manifests/tools.tsv': b'tool_id\texecutable\tversion_ref\tdetails\n',
        'manifests/dependency-closure.tsv': b'logical_path\trole\torigin\tscope\tsha256\tsize_bytes\tproducer_stage_id\n',
        'run-info.txt': (f"execution_id={identity['execution_id']}\noperation={identity['operation']}\n"
                         f"configuration_id={configuration['configuration_id']}\n").encode(),
    }
    # Keep declared outputs until Feedback publication. Data-pack runners own
    # any extra local scratch/output knobs; final retention remains Scope-owned.
    retention = configuration['retention']
    files['.state/runner-retention.conf'] = ''.join(f'{key}=true\n' for key in sorted(retention)).encode()
    for relative, content in files.items():
        atomic_write_bytes(_path(execution_dir, relative), content, mode=0o644, sync_directory=True)
    durable_process.write(checkpoint, binding)


def prepare(execution_dir: Path, configuration: dict[str, Any],
            configuration_sha256: str, base: dict[str, str]) -> dict[str, str]:
    """Verify all context first; initialize files once; return the phase environment.

    Reentry preserves runner/collector output and refuses changed immutable inputs.
    Everything comes from the supplied environment, never the ambient process.
    """
    resolution, resolution_sha256 = _resolution(execution_dir, configuration, configuration_sha256, base)
    root = Path(_required(base, 'VG_REPO_ROOT'))
    design_dir = Path(_required(base, 'VG_DESIGN_DIR'))
    subdesign_dir = Path(_required(base, 'VG_SUBDESIGN_DIR'))
    task_dir = Path(_required(base, 'VG_TASK_DIR'))
    instance_dir = Path(_required(base, 'VG_INSTANCE_DIR'))
    definition = instance_definition.load_instance(instance_dir / 'instance.yaml', root=root)
    snapshot_dir = design_snapshots.snapshot_directory(design_dir, definition['design_snapshot'])
    parameters, fixed_dimensions = _parameters(configuration)
    tool = resolution['tool_environment']
    if configuration['provider']['kind'] == 'container':
        if _required(base, 'VG_CONTAINER_IMAGE_ID') != tool['immutable_runtime_id']:
            raise ValueError('Runner container image identity mismatch')
    environment = {**base, **parameters,
        # These data-pack aliases refer to the Execution, never the Record root.
        'VG_RECORD_DIR': str(execution_dir),
        'VG_SOURCE_TREE_DIR': _required(base, 'VG_SOURCE_DIR'),
        'VG_ASSETS_DIR': str(snapshot_dir / 'assets'),
        'VG_SUBDESIGN_ASSETS_DIR': str(subdesign_dir / 'assets'),
        'VG_TASK_ASSETS_DIR': str(task_dir / 'assets'),
        'VG_INSTANCE_ASSETS_DIR': str(instance_dir / 'assets'),
        'VG_INSTANCE_ORACLE_DIR': str(instance_dir / 'oracle'),
        'VG_EVIDENCE_DIR': str(execution_dir / 'evidence'),
        'VG_EVIDENCE_FORMAT': 'normalized',
        'VG_MANIFESTS_DIR': str(execution_dir / 'manifests'),
        'VG_SOURCE_BINDINGS_PATH': str(execution_dir / 'manifests/source-bindings.yaml'),
        'VG_CANDIDATE_MAP': str(execution_dir / 'manifests/candidate-map.tsv'),
        'VG_RUN_INFO_FILE': str(execution_dir / 'run-info.txt'),
        'VG_RETENTION_FILE': str(execution_dir / '.state/runner-retention.conf'),
        'VG_RUNNER_ID': configuration['runner']['id'],
        'VG_TASK_ID': task_dir.name,
        'VG_TASK_INSTANCE_ID': instance_dir.name,
        'VG_TOOL_ENVIRONMENT_ID': tool['id'],
        'VG_TOOL_ENVIRONMENT_SHA256': tool['sha256'],
        'VG_TOOL_ENVIRONMENT_VERSIONS_JSON': json.dumps(tool.get('verified_versions', []), sort_keys=True),
    }
    # The runner contract exposes these stable metadata paths explicitly.  A
    # task evaluator may consume the execution's run-info file, while a runner
    # may need the enclosing Workspace/Record manifests and candidate map.
    work_dir = Path(_required(base, 'VG_WORK_DIR'))
    record_dir = Path(_required(base, 'VG_RECORD_DIR'))
    environment.update({
        'VG_WORKSPACE_INFO_FILE': str(work_dir / 'workspace.yaml'),
        'VG_RECORD_INFO_FILE': str(record_dir / 'record.yaml'),
        'VG_CANDIDATE_MANIFEST': str(execution_dir / 'manifests/candidate-map.tsv'),
        'VG_RECORDS_DIR': str(record_dir.parent),
        'VG_RUNFILES_DIR': base.get('VG_RUNFILES_DIR', str(record_dir / 'runfiles')),
        'VG_EDA': configuration['runner']['id'],
    })
    if tool.get('execution_platform') is not None:
        environment['VG_TOOL_ENVIRONMENT_EXECUTION_PLATFORM'] = tool['execution_platform']
    identity = {
        'schema_version': 1, 'execution_id': base['VG_EXECUTION_ID'], 'operation': base['VG_OPERATION'],
        'configuration': {key: configuration['source_configuration'][key] for key in ('id', 'sha256')},
        'configuration_origin': configuration.get('configuration_origin', 'instance-default'),
        'candidate_state_sha256': resolution['execution_workspace']['candidate_state_sha256'],
        'design_snapshot': configuration['design_snapshot'],
        'tool_environment': configuration['provider']['tool_environment'],
        'prepared_environment': configuration['provider']['prepared_environment'],
        'runner': {key: configuration['runner'][key] for key in ('id', 'sha256')},
        'default_subject': f'design:{subdesign_dir.name}', 'fixed_dimensions': fixed_dimensions,
    }
    if 'evidence_collector' in configuration:
        identity['evidence_collector'] = {key: configuration['evidence_collector'][key] for key in ('id', 'sha256')}
    inputs = {
        'manifests/source-bindings.yaml': dump_yaml(definition['source_bindings_document']),
        'manifests/candidate-map.tsv': candidate_map_text(definition['candidate_contract']['files']).encode(),
    }
    _initialize(execution_dir, configuration, identity, inputs, {
        'configuration_sha256': configuration_sha256, 'environment_sha256': resolution_sha256})
    task_id = '/'.join((design_dir.name, subdesign_dir.name, task_dir.name))
    run_info = _path(execution_dir, 'run-info.txt')
    existing = run_info.read_text(encoding='utf-8') if run_info.exists() else ''
    if 'task_id=' not in existing:
        atomic_write_bytes(run_info, (existing + f'task_id={task_id}\n').encode(),
                           mode=0o644, sync_directory=True)
    return environment
