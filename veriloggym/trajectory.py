"""Read-only projections of existing Records; never execute or repair a run.

No current Instance registry or tool deployment is needed to read history.
The caller provides a trusted Workspace store and an identity-bound handle.
"""

from __future__ import annotations

import copy
from pathlib import Path
from typing import Any, Mapping

from veriloggym._runtime import validate_protocol_schema as PROTOCOL
from veriloggym._runtime.file_io import sha256_file, sha256_bytes, read_document_bytes, parse_document
from veriloggym._runtime import resource_limits
from veriloggym._runtime.record_store import (
    RecordStoreError as TrajectoryError, WorkspaceContext, RecordContext,
    checked_path as _path, read_document as _document,
    read_reference as _referenced, require_identity as _identity,
    verify_candidate, read_events, read_record,
)
from .contracts import require_safe_id, RuntimeProtocolError
from veriloggym._runtime.project_paths import REPO_ROOT


def make_handle(item: Mapping[str, Any]) -> dict[str, Any] | None:
    if item["work_id"] is None:
        return None
    error = item.get("error")
    terminal = error["record_id"] if error and error["record_id"] else None
    if terminal is None and item["rounds"]:
        terminal = item["rounds"][-1]["record_id"]
    handle = {
        "schema_version": 1, "work_id": item["work_id"],
        "terminal_record_id": terminal, "instance_id": item["instance_id"],
        "definition_sha256": item["definition_sha256"],
    }
    PROTOCOL.validate_document("trajectory-handle", handle)
    return handle


def _optional_metadata(root: Path, relative: str) -> dict[str, Any] | None:
    path = _path(root, relative, regular=False)
    if not path.exists():
        return None
    _path(root, relative)
    document = PROTOCOL._load_document(path)
    if not isinstance(document, dict) or document.get("schema_version") != 1:
        raise TrajectoryError(f"invalid control metadata: {relative}")
    return document


def _read_agent_audit(record, reference, *, include_actions=True):
    data, digest = read_document_bytes(_path(record.record_dir, reference['path']), max_bytes=4 * 1024**2)
    if digest != reference['sha256']:
        raise TrajectoryError('Agent edit audit hash mismatch')
    state = parse_document(data.decode('utf-8'), json_format=True)
    ids = state['action_ids']
    if (state['status'] != 'sealed' or len(ids) != reference['action_count'] or len(set(ids)) != len(ids)
            or set(state['action_sha256']) != set(ids) or state['end_reason'] != reference['end_reason']):
        raise TrajectoryError('Agent edit terminal identity mismatch')
    if not include_actions:
        return state, None
    result = []
    for sequence, action_id in enumerate(ids):
        require_safe_id('Agent action ID', action_id)
        content, digest = read_document_bytes(_path(record.record_dir, '.state/agent-edit/actions/' + action_id + '.json'),
                                              max_bytes=4 * 1024**2)
        if digest != state['action_sha256'][action_id]:
            raise TrajectoryError('Agent action audit hash mismatch')
        action = parse_document(content.decode('utf-8'), json_format=True)
        if action['action_id'] != action_id or action['sequence'] != sequence:
            raise TrajectoryError('Agent action order/identity mismatch')
        public_result = action['result']
        if public_result and public_result.get('output_source') != 'agent-sandbox':
            public_result = {k: v for k, v in public_result.items() if k not in ('stdout', 'stderr')}
        result.append(dict(action_id=action_id, sequence=sequence, kind=action['input']['kind'],
            input_sha256=action['input_sha256'], started_at=action['started_at'], finished_at=action.get('finished_at'),
            result=public_result,
            **({'command': action['input']['arguments']['command']} if action['input']['kind'] == 'bash' else {})))
        # Only the model's own Bash input and sandbox output are public, never
        # controller diagnostics or the private exception stored with an action.
    return state, result


def read_agent_actions(record, reference):
    """Verify the sealed edit audit and return ONLY model-visible action facts."""
    return _read_agent_audit(record, reference)[1]


def read_agent_edit(root, work_id, handle, *, include_actions=True):
    """Read edit ownership/cleanup and sealed actions without reopening a lease.

    An interrupted seal is not a published audit. It remains recoverable by
    the editor, but this reader neither repairs it nor invents a terminal result.
    """
    from .completion_state import encode, session_workspace
    record = read_record(root, work_id, handle['submission_id'])
    directory = _path(record.record_dir, '.state/agent-edit', regular=False)
    model_path = _path(record.record_dir, '.state/model-run.yaml', regular=False)
    actions = None
    model = None
    if record.metadata['state'] == 'sealed' and model_path.exists():
        if include_actions:
            verify_candidate(record)
        model = _document(record.record_dir, '.state/model-run.yaml', 'model-run')
        _identity(model, dict(work_id=work_id, record_id=handle['submission_id'], status='sealed',
            candidate_state_sha256=record.metadata['candidate_state_sha256']))
        _identity(model['context'], dict(request_id=handle['request_id']))
        _identity(model['external'], dict(submission_sha256=handle['payload_sha256']))
        _identity(model['agent_edit'], dict(path='.state/agent-edit/session.json'))
        state, actions = _read_agent_audit(record, model['agent_edit'], include_actions=include_actions)
    else:
        data, _ = read_document_bytes(_path(directory, 'session.json'), max_bytes=4 * 1024**2)
        state = parse_document(data.decode('utf-8'), json_format=True)
    options = state['options']
    if (sha256_bytes(encode(options)) != handle['payload_sha256']
            or state['payload_sha256'] != handle['payload_sha256']
            or options['submission_id'] != handle['submission_id']
            or session_workspace(root, handle['request_id'], options['item_index']) != work_id):
        raise TrajectoryError('Agent edit owner differs from its handle')
    _identity(record.metadata, dict(generation_group_id=options['group_id'],
        generation_index=options['generation_index'], parent_record_id=options['parent_submission_id']))
    if model is not None:
        _identity(model['context'], {k: options[k] for k in ('item_index', 'round_index')})
    if state['status'] not in ('editing', 'closing', 'sealed'):
        raise TrajectoryError('invalid Agent edit status')
    holds_slot = model is None
    if state['status'] == 'closing':
        from veriloggym._runtime.durable_process import resources_settled
        for action_id in state['action_ids']:
            require_safe_id('Agent action ID', action_id)
        jobs = [directory / 'container', *(directory / 'actions' / key for key in state['action_ids'])]
        holds_slot = any((job / 'request.json').exists() and not resources_settled(job) for job in jobs)
    return dict(status={**handle, 'status': state['status'], 'deadline': state['deadline'],
        'actions': len(state['action_ids']), 'output_bytes': state['output_bytes'],
        'end_reason': state['end_reason']}, actions=actions, holds_edit_slot=holds_slot)


def _record_view(record: RecordContext, *, include_diff: bool) -> dict[str, Any]:
    metadata = record.metadata
    if metadata["state"] == "sealed":
        _path(record.record_dir, "runfiles", regular=False)
        _path(record.record_dir, metadata["candidate_files_path"])
        _path(record.record_dir, metadata["candidate_tree_path"])
        verify_candidate(record)
    model = _optional_metadata(record.record_dir, ".state/model-run.yaml")
    if model is not None:
        PROTOCOL.validate_document("model-run", model)
        _identity(model, {"work_id": metadata["work_id"], "record_id": metadata["record_id"]})
        if model["status"] == "sealed" and model["candidate_state_sha256"] != metadata["candidate_state_sha256"]:
            raise TrajectoryError("model result candidate hash disagrees with Record")
        if "external" in model:
            for name in ("prompt", "response"):
                reference = model["external"][name]
                if sha256_file(_path(record.record_dir, reference["path"])) != reference["sha256"]:
                    raise TrajectoryError(f"external model {name} hash mismatch")
        history_reference = (model.get("context") or {}).get("feedback_history")
        if history_reference is not None:
            history = _referenced(record.record_dir, history_reference, "feedback-history")
            _identity(history, {"work_id": metadata["work_id"], "record_id": metadata["record_id"],
                                "instance_id": metadata["instance_id"], "definition_sha256": metadata["definition_sha256"],
                                "request_id": model["context"]["request_id"], "round_index": model["context"]["round_index"]})
    diff: dict[str, Any] = {
        "status": metadata["candidate_diff_status"],
        "change_count": metadata["candidate_diff_change_count"],
        "text": None,
    }
    if include_diff and diff["status"] in ('created', 'partial'):
        path = _path(record.record_dir, metadata["candidate_diff_path"], regular=False)
        if not path.exists():
            diff.update(status="unavailable", reason="candidate diff is missing")
        else:
            _path(record.record_dir, metadata["candidate_diff_path"])
            with path.open('rb') as stream:
                content = stream.read(resource_limits.DIFF_OUTPUT_BYTES + 1)
            if len(content) > resource_limits.DIFF_OUTPUT_BYTES:
                diff.update(status='unavailable', reason='candidate diff exceeds presentation budget')
            else:
                diff.update(text=content.decode("utf-8", errors="replace"), sha256=sha256_bytes(content))

    log = _path(record.record_dir, "executions/runs.tsv", regular=False)
    if log.exists():
        _path(record.record_dir, "executions/runs.tsv")
    events = read_events(log)
    producers = {event['execution_id']: event['eda_run_id'] for event in events
                 if event['event'] == 'execution-created'}
    run_ids = list(dict.fromkeys(event["eda_run_id"] for event in events))
    runs = []
    referenced_executions = set()
    for run_id in run_ids:
        rows = [row for row in events if row["eda_run_id"] == run_id]
        request, terminal = rows[0], rows[-1]
        plan = _referenced(record.record_dir, {
            "path": request["resolved_plan_path"], "sha256": request["resolved_plan_sha256"],
        }, "resolved-evaluation-plan")
        _identity(plan, {"eda_run_id": run_id})
        if plan["eda_scope"] != request["expected_operations"]:
            raise TrajectoryError("resolved plan disagrees with requested EDA Scope")
        executions = []
        scope_references = {}
        for event in rows:
            if event["event"] not in PROTOCOL.EXECUTION_BIND_EVENTS:
                continue
            execution_id = event["execution_id"]
            source_run_id = producers[execution_id]
            relative = f"executions/{event['operation']}/{execution_id}"
            execution = _document(record.record_dir, f"{relative}/execution.yaml", "execution")
            _identity(execution, {
                "work_id": metadata["work_id"], "record_id": metadata["record_id"],
                "eda_run_id": source_run_id, "execution_id": execution_id, "operation": event["operation"],
            })
            execution_feedback = None
            if execution["feedback"] is not None:
                execution_feedback = _referenced(record.record_dir / relative, execution["feedback"], "operation-feedback")
                _identity(execution_feedback, {
                    "work_id": metadata["work_id"], "record_id": metadata["record_id"],
                    "instance_id": metadata["instance_id"], "definition_sha256": metadata["definition_sha256"],
                    "eda_run_id": source_run_id, "execution_id": execution_id, "operation": event["operation"],
                    "execution_status": execution["status"],
                })
                scope_references[event["operation"]] = {
                    "operation": event["operation"], "execution_id": execution_id,
                    "score": execution_feedback["score"],
                    "path": f"{relative}/{execution['feedback']['path']}",
                    "sha256": execution["feedback"]["sha256"],
                }
            executions.append({"identity": execution, "feedback": execution_feedback,
                               "reused": source_run_id != run_id})
            referenced_executions.add(relative)
        scope_feedback = None
        if terminal["scope_feedback_path"] is not None:
            scope_feedback = _referenced(record.record_dir, {
                "path": terminal["scope_feedback_path"], "sha256": terminal["scope_feedback_sha256"],
            }, "scope-feedback")
            _identity(scope_feedback, {
                "work_id": metadata["work_id"], "record_id": metadata["record_id"], "eda_run_id": run_id,
                "instance_id": metadata["instance_id"], "definition_sha256": metadata["definition_sha256"],
            })
            if ({row["operation"]: row for row in scope_feedback["operation_feedback"]} != scope_references
                    or scope_feedback["eda_scope"] != request["expected_operations"]):
                raise TrajectoryError("Scope Feedback disagrees with recorded Execution Feedback")
        runs.append({
            "eda_run_id": run_id, "status": terminal["status"], "eda_scope": request["expected_operations"],
            "executions": executions, "feedback": scope_feedback,
        })
    orphaned = sorted(
        str(path.parent.relative_to(record.record_dir))
        for path in (record.record_dir / "executions").glob("*/*/execution.yaml")
        if str(path.parent.relative_to(record.record_dir)) not in referenced_executions
    )
    return {
        "identity": copy.deepcopy(metadata), "model": model, "diff": diff, "eda_runs": runs,
        **({'agent_actions': read_agent_actions(record, model['agent_edit'])} if model and model.get('agent_edit') else {}),
        **_request_results(record),
        "issues": (["model invocation metadata is unavailable"] if model is None else [])
                  + [f"execution has no creation event: {path}" for path in orphaned],
    }


def _request_results(record):
    from . import request_outcomes
    results = []
    for path in sorted((record.record_dir / 'executions/.state').glob('*/request-result.json')):
        result = request_outcomes.feedback(record, call_id=path.parent.name)
        results.append({key: result[key] for key in
            ('request_failure', 'eda_run_id', 'score', 'text', 'failure_kind', 'failure_policy', 'created_at')})
    return {'request_results': results} if results else {}


def read_trajectory(handle: Mapping[str, Any], workspaces_root: Path, *, include_diff: bool = False) -> dict[str, Any]:
    if type(include_diff) is not bool:
        raise TrajectoryError("include_diff must be Boolean")
    handle = dict(handle)
    PROTOCOL.validate_document("trajectory-handle", handle)
    root = workspaces_root.resolve()
    work_dir = _path(root, handle["work_id"], regular=False)
    workspace_document = _document(work_dir, "workspace.yaml", "workspace")
    _identity(workspace_document, {key: handle[key] for key in ("work_id", "instance_id", "definition_sha256")})
    workspace = WorkspaceContext(root, work_dir, workspace_document)
    chain = []
    seen = set()
    record_id = handle["terminal_record_id"]
    while record_id is not None:
        if record_id in seen:
            raise TrajectoryError("cycle in Record parent chain")
        require_safe_id("Record ID", record_id)
        seen.add(record_id)
        record_dir = _path(work_dir, f"records/{record_id}", regular=False)
        metadata = _document(record_dir, "record.yaml", "record")
        _identity(metadata, {**{key: handle[key] for key in ("work_id", "instance_id", "definition_sha256")}, "record_id": record_id})
        chain.append(RecordContext(workspace, record_dir, metadata))
        record_id = metadata["parent_record_id"]
    chain.reverse()
    for index, record in enumerate(chain):
        if record.metadata["step_index"] != index:
            raise TrajectoryError("Record step index disagrees with parent chain")
    rollout = _optional_metadata(work_dir, ".state/rollout.yaml")
    failure = _optional_metadata(work_dir, ".state/item-failure.yaml")
    for control in (rollout, failure):
        if control is not None:
            _identity(control, {"work_id": handle["work_id"]})
    return {
        "schema_version": 1, "handle": handle,
        "records": [_record_view(record, include_diff=include_diff) for record in chain],
        "rollout": rollout, "item_failure": failure,
        "rollout_applies_to_terminal": (
            rollout is not None and rollout.get("terminal_record_id") == handle["terminal_record_id"]
        ),
    }


def load_trajectory(
    handle: Mapping[str, Any], *, workspaces_root: str | Path = REPO_ROOT / "workspaces",
    include_diff: bool = False,
) -> dict[str, Any]:
    """Read history without a model, EDA, current Dataset, or sandbox runtime."""
    from .types import GymError
    try:
        return read_trajectory(handle, Path(workspaces_root), include_diff=include_diff)
    except (TrajectoryError, RuntimeProtocolError, PROTOCOL.ProtocolValidationError, OSError, ValueError, TypeError) as exc:
        raise GymError(f"cannot read trajectory: {exc}") from exc
