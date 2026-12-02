"""Trusted, immutable file composition; never expose an Execution directory.

Composition is a caller policy, not an Agent tool argument. Public copies are
completed before raw outputs are cleaned. Descendants mount individual files.
"""
from __future__ import annotations

import copy
import base64
from datetime import datetime, timedelta, timezone
import hashlib
import json
import os
from pathlib import Path
import shutil
import tempfile

from veriloggym._runtime import validate_protocol_schema as PROTOCOL
from veriloggym._runtime.project_paths import REPO_ROOT
from veriloggym._runtime.file_io import sha256_file, fsync_directory
from veriloggym._runtime.record_store import checked_path, read_record, atomic_write_bytes
from .contracts import RuntimeProtocolError
from .contracts import FeedbackPackageError, _require
from .waveforms import WaveformError, vcd_window


def encode(document):
    return (json.dumps(document, sort_keys=True, ensure_ascii=False, allow_nan=False, indent=2) + "\n").encode()


def safe_path(root, relative, *, regular=False):
    try:
        return checked_path(root, relative, regular=regular)
    except ValueError as exc:
        raise FeedbackPackageError(str(exc)) from exc


def read_composition(value):
    if isinstance(value, dict):
        document = copy.deepcopy(value)
    else:
        source = Path(value)
        _require(not source.is_symlink() and source.is_file() and source.stat().st_size <= 2 * 1024 * 1024,
                 "Feedback composition must be a bounded regular file")
        document = PROTOCOL._load_document(source)
    PROTOCOL.validate_document("feedback-composition", document)
    return document


def _source(entry, record, payload, executions):
    kind = entry["kind"]
    provenance = {"kind": kind}
    if kind == "feedback":
        return encode(payload), provenance, None, None
    if kind == "text":
        return entry["text"].encode(), provenance, None, None
    if kind == "candidate-diff":
        from veriloggym._runtime import protocol_runtime as runtime
        _reference, text = runtime.candidate_diff_feedback(record, True)
        return text.encode(), {**provenance, "parent_record_id": record.metadata["parent_record_id"]}, None, None
    execution = executions.get(entry["operation"])
    if execution is None:
        return None, provenance, None, ("not-applicable", "operation-not-selected")
    directory, identity = execution
    provenance.update(operation=entry["operation"], execution_id=identity["execution_id"],
                      configuration_sha256=identity["configuration_sha256"])
    try:
        source = safe_path(directory, entry["source_path"], regular=True)
    except FileNotFoundError:
        reason = "stage-not-dispatched" if identity["failure_kind"] == "dependency_failure" else "not-generated"
        return None, provenance, None, ("not-produced", reason)
    maximum = min(entry.get('max_bytes', 8 * 1024 * 1024), 64 * 1024 * 1024)
    if source.stat().st_size > maximum:
        return None, provenance, None, ("unavailable", "source-size-limit")
    with source.open('rb') as stream:
        data = stream.read(maximum + 1)
    if len(data) > maximum:
        return None, provenance, None, ('unavailable', 'source-size-limit')
    provenance["source_sha256"] = hashlib.sha256(data).hexdigest()
    provenance["source_size_bytes"] = len(data)
    if kind == "vcd-window":
        try:
            data, waveform = vcd_window(data, entry["signals"], entry["start_tick"], entry["end_tick"])
            waveform["case_id"] = entry["case_id"]
        except (WaveformError, UnicodeError, ValueError, IndexError):
            return None, provenance, None, ("corrupt", "waveform-projection-failed")
        return data, provenance, waveform, None
    if "start_line" in entry or "line_count" in entry:
        start = entry.get("start_line", 1) - 1
        data = b"".join(data.splitlines(keepends=True)[start:start + entry.get("line_count", 100000)])
    return data, provenance, None, None


def publish(record, payload, composition):
    """Build privately, check every selected output, atomically publish once."""
    from veriloggym._runtime import protocol_runtime as runtime
    composition = read_composition(composition)
    config_bytes = encode(composition)
    config_hash = hashlib.sha256(config_bytes).hexdigest()
    relative = f"feedback/public/{payload['feedback_id']}"
    final = safe_path(record.record_dir, relative)
    if final.exists():
        manifest, digest = PROTOCOL.read_document(safe_path(final, "manifest.json", regular=True), "feedback-bundle")
        _require(manifest["composition_sha256"] == config_hash and manifest["record_id"] == record.record_id
                 and manifest["request_id"] == payload["request_id"], "cannot replace published Feedback composition")
        return {"path": f"{relative}/manifest.json", "sha256": digest}
    executions = {}
    query = runtime.query_eda_run(record.workspace.work_id, record.record_id, record.workspace.work_dir.parent, payload["eda_run_id"])
    for row in query["executions"]:
        directory, identity = runtime._find_execution(record, row["execution_id"])
        executions[row["operation"]] = (directory, identity)
    final.parent.mkdir(parents=True, exist_ok=True)
    staged = Path(tempfile.mkdtemp(prefix=".publishing-", dir=final.parent))
    try:
        files = []
        total_bytes = 0
        for entry in composition["files"]:
            data, provenance, waveform, missing = _source(entry, record, payload, executions)
            if data is not None and len(data) > entry.get("max_bytes", 8 * 1024 * 1024):
                data, missing = None, ("unavailable", "publication-size-limit")
            descriptor = {"path": entry["path"], "media_type": entry["media_type"],
                "availability": missing[0] if missing else "available", "reason": missing[1] if missing else None,
                "size_bytes": len(data) if data is not None else None,
                "sha256": hashlib.sha256(data).hexdigest() if data is not None else None,
                "source": provenance, "waveform": waveform}
            if data is not None:
                total_bytes += len(data)
                _require(total_bytes <= 64 * 1024 * 1024, "public Feedback bundle exceeds 64 MiB")
                destination = safe_path(staged, "files/" + entry["path"])
                atomic_write_bytes(destination, data, mode=0o444)
            files.append(descriptor)
        expires = None
        if composition.get("retention_seconds") is not None:
            created = datetime.fromisoformat(payload["created_at"].replace("Z", "+00:00"))
            expires = (created + timedelta(seconds=composition["retention_seconds"])).isoformat().replace("+00:00", "Z")
        manifest = {"schema_version": 1,
            **{key: payload[key] for key in ("feedback_id", "request_id", "work_id", "record_id", "eda_run_id", "round_index", "created_at")},
            **{key: record.metadata[key] for key in ("instance_id", "definition_sha256", "candidate_state_sha256")},
            "composition_sha256": config_hash, "keep_files": composition.get("keep-files", True),
            "expires_at": expires, "files": files}
        PROTOCOL.validate_document("feedback-bundle", manifest)
        atomic_write_bytes(staged / "manifest.json", encode(manifest), mode=0o444)
        config_path = safe_path(record.record_dir, f"feedback/configurations/{payload['eda_run_id']}.json")
        if config_path.exists():
            _require(config_path.read_bytes() == config_bytes, "Feedback composition snapshot changed")
        else:
            atomic_write_bytes(config_path, config_bytes, mode=0o444)
        os.rename(staged, final)
        fsync_directory(final.parent)
        return {"path": f"{relative}/manifest.json", "sha256": sha256_file(final / "manifest.json")}
    finally:
        if staged.exists():
            shutil.rmtree(staged)


def inspect_bundle(record, feedback_id, expected_sha256):
    root = safe_path(record.record_dir, f"feedback/public/{feedback_id}")
    manifest_path = safe_path(root, "manifest.json", regular=True)
    try:
        document, _ = PROTOCOL.read_document(manifest_path, "feedback-bundle", expected_sha256=expected_sha256)
    except PROTOCOL.ProtocolValidationError as exc:
        raise FeedbackPackageError(f"public Feedback manifest changed: {exc}") from exc
    _require(document["feedback_id"] == feedback_id and document["record_id"] == record.record_id
             and document["work_id"] == record.workspace.work_id, "public Feedback bundle identity mismatch")
    return root, document


def _deleted_files(root, document):
    if not (root / "cleanup.json").exists():
        return set()
    marker = safe_path(root, "cleanup.json", regular=True)
    cleanup = json.loads(marker.read_bytes())
    _require(cleanup.get("feedback_id") == document["feedback_id"]
             and cleanup.get("manifest_sha256") == sha256_file(root / "manifest.json")
             and isinstance(cleanup.get("deleted"), list)
             and all(isinstance(name, str) for name in cleanup["deleted"])
             and set(cleanup["deleted"]) <= {row["path"] for row in document["files"]},
             "invalid Feedback cleanup marker")
    return set(cleanup["deleted"])


def _file_state(root, entry, deleted, *, read=False):
    status, data = entry["availability"], None
    if status == "available":
        try:
            candidate = safe_path(root, "files/" + entry["path"], regular=True)
            if candidate.stat().st_size != entry["size_bytes"]:
                return "corrupt", None
            if read:
                # Bound the read even if a file grows after the stat check.
                with candidate.open("rb") as stream:
                    data = stream.read(entry["size_bytes"] + 1)
                digest = hashlib.sha256(data).hexdigest()
                if len(data) != entry["size_bytes"]:
                    return "corrupt", None
            else:
                digest = sha256_file(candidate)
            status = "available" if digest == entry["sha256"] else "corrupt"
        except FileNotFoundError:
            status = "deleted" if entry["path"] in deleted else "unavailable"
        except (OSError, ValueError, RuntimeProtocolError):
            status = "corrupt"
    return status, data if status == "available" else None


def file_states(root, document):
    deleted = _deleted_files(root, document)
    return {entry["path"]: _file_state(root, entry, deleted)[0] for entry in document["files"]}


def _request_bundle(request_id, item_index, round_index, workspaces_root):
    from .request_store import read_request
    _require(type(item_index) is int and item_index >= 0 and type(round_index) is int and round_index >= 0,
             "Feedback indexes must be nonnegative integers")
    request = read_request(request_id, Path(workspaces_root))
    return _bundle_from_request(request, item_index, round_index, workspaces_root)


def _bundle_from_request(request, item_index, round_index, workspaces_root):
    _require(request["feedback"] is not None, "request has no published batch Feedback")
    items = request["feedback"]["items"]
    _require(item_index < len(items), "unknown Feedback item")
    item = items[item_index]
    _require(round_index < len(item["rounds"]), "unknown Feedback round")
    row = item['rounds'][round_index]
    reference = row.get("feedback_bundle")
    _require(reference is not None, "Feedback files were not enabled for this round")
    record = read_record(Path(workspaces_root), item["work_id"], reference["record_id"])
    root, manifest = inspect_bundle(record, reference["feedback_id"], reference["sha256"])
    _require(manifest["request_id"] == request["request_id"] and manifest["round_index"] == row['round_index']
             and manifest["record_id"] == row['record_id'] and manifest['eda_run_id'] == row['eda_run_id']
             and len(manifest["files"]) == reference["file_count"], "Feedback reference identity mismatch")
    return root, manifest


def get_feedback_files(request_id, *, item_index=0, round_index=0, workspaces_root=REPO_ROOT / "workspaces"):
    """Read pinned public metadata by request/index, without knowing file layout."""
    root, manifest = _request_bundle(request_id, item_index, round_index, workspaces_root)
    states = file_states(root, manifest)
    return {**manifest, "files": [{**row, "availability": states[row["path"]]} for row in manifest["files"]]}


def read_feedback_file(request_id, filename, *, item_index=0, round_index=0,
                       workspaces_root=REPO_ROOT / "workspaces"):
    root, manifest = _request_bundle(request_id, item_index, round_index, workspaces_root)
    row = next((row for row in manifest["files"] if row["path"] == filename), None)
    if row is None:
        return {"status": "denied", "reason": "not-authorized"}
    state, data = _file_state(root, row, _deleted_files(root, manifest), read=True)
    if state != "available":
        return {"status": "corrupt" if state == "corrupt" else "unavailable", "reason": state}
    if row["media_type"].startswith("text/") or row["media_type"] in {"application/json", "application/x-ndjson"}:
        try:
            content, encoding = data.decode("utf-8"), "utf-8"
        except UnicodeError:
            return {"status": "corrupt", "reason": "invalid-text-encoding"}
    else:
        content, encoding = base64.b64encode(data).decode(), "base64"
    return {"status": "ok", "file": row, "content": content, "encoding": encoding}


def collect_feedback_files(request_id, *, workspaces_root=REPO_ROOT / "workspaces", now=None):
    """Explicit, idempotent GC of selected public copies after the whole request.

    In-flight requests pin every ancestor, even if its TTL has elapsed. Failed
    requests without a published batch are conservatively retained for recovery.
    Raw EDA retention is independent; manifests and score/text never expire here.
    """
    from .request_store import read_request
    from veriloggym._runtime import storage_accounting as storage
    request = read_request(request_id, Path(workspaces_root))
    report = {"request_id": request_id, "deleted": [], "errors": [], "pinned": request["status"] == "running"}
    if report["pinned"] or request["feedback"] is None:
        return report
    instant = now or datetime.now(timezone.utc)
    for item_index, item in enumerate(request["feedback"]["items"]):
        for round_index, row in enumerate(item["rounds"]):
            if "feedback_bundle" not in row:
                continue
            try:
                root, manifest = _bundle_from_request(request, item_index, round_index, workspaces_root)
                expiry = datetime.fromisoformat(manifest["expires_at"].replace("Z", "+00:00")) if manifest["expires_at"] else None
                if manifest["keep_files"] and (expiry is None or instant < expiry):
                    continue
                states = file_states(root, manifest)
                selected = [name for name, state in states.items() if state in {"available", "deleted"}]
                with storage.path_mutation(workspaces_root, root):
                    for name in selected:
                        if states[name] == "available":
                            safe_path(root, "files/" + name, regular=True).unlink()
                            report["deleted"].append({"feedback_id": manifest["feedback_id"], "path": name})
                    atomic_write_bytes(safe_path(root, "cleanup.json"), encode({
                        "schema_version": 1, "feedback_id": manifest["feedback_id"],
                        "manifest_sha256": sha256_file(root / "manifest.json"),
                        "deleted": selected, "completed_at": instant.isoformat(),
                        "reason": "keep-files=false" if not manifest["keep_files"] else "expired"}), mode=0o444)
            except (OSError, ValueError, RuntimeProtocolError) as exc:
                report["errors"].append({"item_index": item_index, "round_index": round_index, "error": str(exc)})
    return report
