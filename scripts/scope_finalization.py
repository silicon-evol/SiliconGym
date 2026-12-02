"""Publish selected feedback, then clean a completed Scope; safe to retry.

EDA terminal feedback is immutable. Publication receipts and the existing
per-Execution cleanup journals let either caller resume these remaining steps
without dispatching a worker or recomputing a score.
"""
from __future__ import annotations

from veriloggym._runtime import durable_process as process
from veriloggym._runtime import environment_runtime as environment
from veriloggym._runtime import protocol_runtime as runtime


def completed_scope(record, eda_run_id, *, defer_cleanup=False, execution_errors=(), postprocess_admission=None):
    event = runtime._run_events(record, eda_run_id)[-1]
    path = f"feedback/{eda_run_id}.yaml"
    if (event["event"] != "completed" or event["scope_feedback_path"] != path
            or runtime.sha256_file(record.record_dir / path) != event["scope_feedback_sha256"]):
        raise runtime.RuntimeProtocolError("Completed Scope Feedback identity/hash mismatch")
    result = {
        "eda_run_id": eda_run_id, "feedback_path": path,
        "query": runtime.query_eda_run(record.workspace.work_id, record.record_id,
                                       record.workspace.workspaces_root, eda_run_id),
        "execution_errors": list(execution_errors),
        "cleanup_errors": [], "artifact_cleanup_errors": [], "cleanup_deferred": True,
    }
    if not defer_cleanup:
        finish(record, result, postprocess_admission=postprocess_admission)
    return result


def finish(record, result, *, publication=None, postprocess_admission=None):
    """Resume publication before cleanup, preserving committed public bytes.

    A publication failure leaves its frozen request for the next caller. Cleanup
    errors are current retryable failures, separate from EDA diagnostics. A
    qualified pre-Run result can publish but has no Execution cleanup to perform.
    """
    run_id = result["eda_run_id"]
    if run_id is not None:
        runtime.require_safe_id("EDA Run ID", run_id)
    from veriloggym.request_outcomes import call_path
    call_id = run_id if run_id is not None else result['request_failure']['call_id']
    directory = record.record_dir / call_path(call_id, '')
    if (publication is None and not (directory/'publication-request.json').exists()
            and (run_id is None or not result['cleanup_deferred'])):
        return result
    directory.mkdir(parents=True, exist_ok=True, mode=0o700)
    # One lock order for direct finish and an already gated feedback-delivery:
    # post slot before finalization.lock, never the reverse. Necessary terminal
    # publication/cleanup is not cancelled by the child's earlier stop flag.
    with process.host_phase(postprocess_admission, directory, 'finalization'):
        with process.lock(directory / "finalization.lock"):
            if publication is not None or (directory / 'publication-request.json').exists():
                _publish(record, result, directory, publication)
            if run_id is not None and result["cleanup_deferred"]:
                _cleanup(record, result)
    return result


def _publish(record, result, directory, publication):
    run_id = result['eda_run_id']
    request_path = directory / "publication-request.json"
    if publication is not None or request_path.exists():
        from veriloggym import feedback_history, feedback_packages
        from veriloggym.types import ModelContext
        if publication is not None:
            publication = {"context": vars(ModelContext(**publication["context"])), "composition":
                feedback_packages.read_composition(publication["composition"])
                if publication["composition"] is not None else None}
        if request_path.exists():
            frozen = process.read(request_path)
            if publication is not None and publication != frozen:
                raise feedback_history.FeedbackHistoryError("Feedback publication request changed during recovery")
            publication = frozen
        else:
            process.write(request_path, publication)
        receipt_path = directory / "public-feedback.json"
        published = process.read(receipt_path) if receipt_path.exists() else result.get("public_feedback")
        entry = feedback_history.publish_feedback(record, ModelContext(**publication["context"]),
            run_id, publication["composition"], published=published, request_failure=result.get('request_failure'))
        if not receipt_path.exists():
            process.write(receipt_path, entry)
        result["public_feedback"] = entry


def _cleanup(record, result):
    # Every Execution owns its idempotent environment/artifact cleanup receipt.
    # Retry all of them: one failure must not prevent another from finishing.
    result["cleanup_errors"], result["artifact_cleanup_errors"] = [], []
    work_id, record_id, root = record.workspace.work_id, record.record_id, record.workspace.workspaces_root
    for row in result["query"]["executions"]:
        if row.get('reused'):
            # A borrowed producer is already finalized under its own policy.
            # This Run neither rewrites its manifest nor deletes its outputs.
            continue
        label = f"{row['operation']} ({row['execution_id']})"
        try:
            environment.cleanup_execution(work_id, record_id, row["execution_id"], root)
        except Exception as exc:
            result["cleanup_errors"].append(f"{label}: {exc}")
        try:
            runtime.finalize_execution_artifacts(work_id, record_id, root, row["execution_id"])
        except Exception as exc:
            result["artifact_cleanup_errors"].append(f"{label}: {exc}")
    result["cleanup_deferred"] = bool(result["cleanup_errors"] or result["artifact_cleanup_errors"])
