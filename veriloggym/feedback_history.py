"""Trusted local publication and ancestry grants for the Agent feedback reader.

Only score/text is projected once per completed EDA Run or qualified pre-Run failure. Descendants bind those
individual immutable files, not ancestor directories, Evidence, or raw logs.
There is no Registry lookup, scoring, replay, retention GC, or remote service.
"""

from __future__ import annotations

import hashlib
import json
from pathlib import Path

from veriloggym._runtime import validate_protocol_schema as PROTOCOL, score_policy
from veriloggym._runtime.file_io import sha256_file
from veriloggym._runtime.record_store import (
    RecordStoreError as FeedbackHistoryError, checked_path as _path,
    read_document as _document, RecordContext, read_events, atomic_write_bytes,
)
from .contracts import require_safe_id, RuntimeProtocolError

from . import feedback_client
from . import feedback_packages

TOOL_PATH = Path(feedback_client.__file__).resolve()
GUEST_TOOL = "/tools/feedback.py"
INDEX_PATH = "feedback/history.json"


def _require(condition, message):
    if not condition:
        raise FeedbackHistoryError(message)


def _same(document, expected):
    _require(all(document.get(key) == value for key, value in expected.items()), "feedback history identity/authorization mismatch")


def _identity(context):
    return {key: getattr(context, key) for key in ("request_id", "work_id", "record_id", "instance_id", "definition_sha256", "round_index")}


def _ancestors(record, context):
    _same(record.metadata, {key: getattr(context, key) for key in ("work_id", "record_id", "instance_id", "definition_sha256")})
    result, seen = {}, {record.record_id}
    parent_id = record.metadata["parent_record_id"]
    child_step = record.metadata["step_index"]
    while parent_id is not None:
        require_safe_id("ancestor Record ID", parent_id)
        _require(parent_id not in seen, "cycle in feedback ancestry")
        seen.add(parent_id)
        relative = f"records/{parent_id}"
        metadata = _document(record.workspace.work_dir, f"{relative}/record.yaml", "record")
        _same(metadata, {"work_id": context.work_id, "record_id": parent_id,
                         "instance_id": context.instance_id, "definition_sha256": context.definition_sha256,
                         "state": "sealed", "step_index": child_step - 1})
        result[parent_id] = RecordContext(record.workspace, record.workspace.work_dir / relative, metadata)
        parent_id, child_step = metadata["parent_record_id"], metadata["step_index"]
    return result


def _owner(record, context, round_index):
    model = _document(record.record_dir, ".state/model-run.yaml", "model-run")
    _same(model, {"work_id": context.work_id, "record_id": record.record_id, "status": "sealed",
                  "candidate_state_sha256": record.metadata["candidate_state_sha256"]})
    _require(isinstance(model["context"], dict), "feedback history has no admitted model owner")
    _same(model["context"], {**{key: getattr(context, key) for key in ("request_id", "batch_id", "batch_index", "item_index")},
                             "round_index": round_index})


def read_source(record, eda_run_id, request_failure=None):
    if eda_run_id is None:
        from .request_outcomes import feedback
        result = feedback(record, request_failure)
        return result, result['request_failure']['sha256']
    require_safe_id("feedback EDA Run ID", eda_run_id)
    path = _path(record.record_dir, "executions/runs.tsv")
    events = [row for row in read_events(path) if row["eda_run_id"] == eda_run_id]
    _require(bool(events), "feedback source EDA Run is not recorded")
    terminal = events[-1]
    _require(terminal["event"] == "completed" and terminal["status"] == "completed", "feedback source EDA Run is not complete")
    relative = f"feedback/{eda_run_id}.yaml"
    _require(terminal["scope_feedback_path"] == relative, "unexpected feedback source path")
    path = _path(record.record_dir, relative)
    try:
        source, digest = PROTOCOL.read_document(path, "scope-feedback",
                                               expected_sha256=terminal["scope_feedback_sha256"])
    except PROTOCOL.ProtocolValidationError as exc:
        raise FeedbackHistoryError(f"invalid feedback source: {exc}") from exc
    _same(source, {**{key: record.metadata[key] for key in ("work_id", "record_id", "instance_id", "definition_sha256")},
                   "eda_run_id": eda_run_id})
    return source, digest


def _feedback_id(work_id, record_id, eda_run_id, request_failure=None):
    source = eda_run_id if eda_run_id is not None else {'call_id': (request_failure or {}).get('call_id', 'default')}
    data = json.dumps([work_id, record_id, source], separators=(",", ":")).encode()
    return "feedback-" + hashlib.sha256(data).hexdigest()[:24]


def _payload(record, context, eda_run_id, round_index, source):
    return {"schema_version": 1, "feedback_id": _feedback_id(context.work_id, record.record_id, eda_run_id, source.get('request_failure')),
            "request_id": context.request_id, "work_id": context.work_id, "record_id": record.record_id,
            "eda_run_id": eda_run_id, "round_index": round_index, "created_at": source["created_at"],
            "score": source["score"], "text": source["text"],
            **({'request_failure': source['request_failure']} if 'request_failure' in source else {}),
            **score_policy.fields(source)}


def _encode(document):
    return (json.dumps(document, sort_keys=True, ensure_ascii=False, allow_nan=False, indent=2) + "\n").encode()


def _write_once(root, relative, document, kind):
    PROTOCOL.validate_document(kind, document)
    data = _encode(document)
    path = _path(root, relative, regular=False)
    if path.exists():
        with _path(root, relative).open('rb') as stream:
            _require(stream.read(len(data) + 1) == data, "refusing to replace a published feedback file")
    else:
        atomic_write_bytes(path, data, mode=0o444)
    return hashlib.sha256(data).hexdigest()


def publish_feedback(record, context, eda_run_id, composition=None, *, published=None, request_failure=None):
    """Publish a projection directly from the verified terminal result.

    The caller supplies identity and composition, never a second score/text
    payload. An existing durable-owner receipt is verified and reused.
    """
    _same(record.metadata, {key: getattr(context, key) for key in ("work_id", "record_id", "instance_id", "definition_sha256")})
    _require(record.metadata["state"] == "sealed", "cannot publish feedback for an unsealed Record")
    _owner(record, context, context.round_index)
    if published is not None:
        # Recheck the receipt against current files once, before reusing it.
        _same(published, {"feedback_id": _feedback_id(context.work_id, record.record_id, eda_run_id, request_failure),
              "record_id": record.record_id, "eda_run_id": eda_run_id,
              "round_index": context.round_index, "availability": "available", "reason": None})
        _require(("bundle" in published) == (composition is not None), "Feedback composition receipt mismatch")
        bundle = _read_published(record, context, published)
        if composition is not None:
            config = feedback_packages.read_composition(composition)
            _root, manifest = bundle
            _require(manifest["composition_sha256"] == hashlib.sha256(feedback_packages.encode(config)).hexdigest(),
                     "Feedback composition changed after owner publication")
        return dict(published)
    source, scope_sha256 = read_source(record, eda_run_id, request_failure)
    document = _payload(record, context, eda_run_id, context.round_index, source)
    bundle = None
    if composition is not None:
        reference = feedback_packages.publish(record, document, composition)
        _root, manifest = feedback_packages.inspect_bundle(record, document["feedback_id"], reference["sha256"])
        bundle = {"sha256": reference["sha256"], "file_count": len(manifest["files"])}
        document["bundle"] = bundle
    digest = _write_once(record.record_dir, f"feedback/public/{document['feedback_id']}.json", document, "public-feedback")
    return {**{key: document[key] for key in ("feedback_id", "record_id", "eda_run_id", "round_index")},
            "sha256": digest, "scope_sha256": scope_sha256 if document['eda_run_id'] is not None else None,
            **({'request_failure': source['request_failure']} if 'request_failure' in source else {}),
            "availability": "available", "reason": None,
            **({"bundle": bundle} if bundle else {})}


def _read_published(parent, context, entry, *, return_document=False):
    """Verify current source, public projection and optional bundle together."""
    source, digest = read_source(parent, entry["eda_run_id"], entry.get('request_failure'))
    if 'request_failure' in entry:
        _require(entry['request_failure'] == source.get('request_failure') and entry['scope_sha256'] is None,
                 'authorized request result changed')
    else:
        _require(digest == entry["scope_sha256"], "authorized feedback source changed")
    expected = _payload(parent, context, entry["eda_run_id"], entry["round_index"], source)
    bundle = None
    if "bundle" in entry:
        bundle = feedback_packages.inspect_bundle(parent, entry["feedback_id"], entry["bundle"]["sha256"])
        _root, manifest = bundle
        _same(manifest, {"request_id": context.request_id, "round_index": entry["round_index"], "eda_run_id": entry["eda_run_id"]})
        _require(len(manifest["files"]) == entry["bundle"]["file_count"], "Feedback file count changed")
        expected["bundle"] = entry["bundle"]
    _require(expected["feedback_id"] == entry["feedback_id"], "feedback ID/source mismatch")
    path = _path(parent.record_dir, f"feedback/public/{entry['feedback_id']}.json")
    encoded = _encode(expected)
    with path.open('rb') as stream:
        data = stream.read(len(encoded) + 1)
    _require(hashlib.sha256(data).hexdigest() == entry["sha256"] and data == encoded, "published feedback changed")
    return expected if return_document else bundle


def _availability(parent, context, entry):
    try:
        return "available", None, _read_published(parent, context, entry)
    except FileNotFoundError:
        return "unavailable", "missing", None
    except (OSError, ValueError, RuntimeProtocolError):
        return "corrupt", "integrity", None


def _authorize(record, context, entries):
    parents = _ancestors(record, context)
    previous_step = -1
    for entry in entries:
        _require(entry["record_id"] in parents, "feedback source is not an authorized ancestor")
        step = parents[entry['record_id']].metadata['step_index']
        _require(step >= previous_step, 'feedback history is not in candidate ancestry order')
        previous_step = step
        _require(entry["feedback_id"] == _feedback_id(context.work_id, entry["record_id"], entry["eda_run_id"], entry.get('request_failure')),
                 "feedback ID does not belong to this Workspace/source")
        _owner(parents[entry["record_id"]], context, entry["round_index"])
    return parents


def prepare_history(record, context, entries):
    """Freeze this invocation's explicit ancestor grant; no private paths inside."""
    index = {"schema_version": 1, **_identity(context), "tool_sha256": sha256_file(TOOL_PATH),
             "entries": [dict(row) for row in entries]}
    PROTOCOL.validate_document("feedback-history", index)
    parents = _authorize(record, context, index["entries"])
    for entry in index["entries"]:
        entry["availability"], entry["reason"], bundle = _availability(parents[entry["record_id"]], context, entry)
        if bundle is not None:
            root, manifest = bundle
            entry["file_states"] = feedback_packages.file_states(root, manifest)
    # An empty mountpoint lives here; the file bytes remain in their source
    # Records. No symlink from a model directory can select another host file.
    directory = _path(record.record_dir, "feedback/history", regular=False)
    directory.mkdir(exist_ok=True)
    return _write_once(record.record_dir, INDEX_PATH, index, "feedback-history")


def authorized_mounts(record, context):
    """Recheck the frozen grant immediately before constructing Agent mounts."""
    path = _path(record.record_dir, INDEX_PATH)
    try:
        index, _ = PROTOCOL.read_document(path, "feedback-history",
                                          expected_sha256=context.feedback_history_sha256)
    except PROTOCOL.ProtocolValidationError as exc:
        raise FeedbackHistoryError(f"feedback history grant changed: {exc}") from exc
    _same(index, _identity(context))
    _require(not TOOL_PATH.is_symlink() and sha256_file(TOOL_PATH) == index["tool_sha256"], "feedback tool changed after grant")
    parents = _authorize(record, context, index["entries"])
    mounts = [(GUEST_TOOL, TOOL_PATH, "read-only")]
    for entry in index["entries"]:
        if entry["availability"] != "available":
            continue
        parent = parents[entry["record_id"]]
        status, _reason, bundle = _availability(parent, context, entry)
        _require(status == "available", "feedback source changed after grant; refusing Agent mount")
        mounts.append((f"/feedback/history/{entry['feedback_id']}.json",
                       _path(parent.record_dir, f"feedback/public/{entry['feedback_id']}.json"), "read-only"))
        if bundle is not None:
            root, manifest = bundle
            states = feedback_packages.file_states(root, manifest)
            _require(states == entry["file_states"], "Feedback files changed after history grant")
            guest = f"/feedback/history/{entry['feedback_id']}"
            mounts.append((guest + "/manifest.json", root / "manifest.json", "read-only"))
            for item in manifest["files"]:
                if states[item["path"]] == "available":
                    mounts.append((guest + "/files/" + item["path"], feedback_packages.safe_path(root, "files/" + item["path"], regular=True), "read-only"))
    return mounts
