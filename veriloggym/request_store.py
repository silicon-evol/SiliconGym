"""Small local call journal; Records remain the source of candidate/EDA history.

Ordinary facade calls have one creating writer. External-completion sessions
may reopen this journal under their exclusive file lease. Atomic publication
allows read-only queries. EDA ownership remains in the separate Runtime.
"""

from __future__ import annotations

import copy
import threading
import time
import uuid
from datetime import datetime
from pathlib import Path
from typing import Any, Mapping

from veriloggym._runtime.file_io import sha256_file
from veriloggym._runtime.record_store import (
    RecordStoreError, checked_path as _path, read_document as _document,
    read_reference as _referenced, require_identity as _identity, utc_now, atomic_write_yaml,
)
from .contracts import require_safe_id, RuntimeProtocolError
from veriloggym._runtime.project_paths import REPO_ROOT
from veriloggym._runtime import validate_protocol_schema as PROTOCOL
from veriloggym._runtime import request_faults
from veriloggym._runtime import storage_accounting as storage
from .types import GymError

from .trajectory import make_handle


def timing(created_at: str | None, started_at: str | None = None,
           finished_at: str | None = None, elapsed_seconds: float | None = None) -> dict[str, Any]:
    return dict(created_at=created_at, started_at=started_at,
                finished_at=finished_at, elapsed_seconds=elapsed_seconds)


class RequestJournal:
    def __init__(self, root: Path, batch: Mapping[str, Any], adapter_id: str,
                 run_options: Mapping[str, Any], *, request_id: str | None = None) -> None:
        selected = storage.policy(root)
        if selected is not None:
            if selected['limits'] != run_options.get('storage_limits', {}):
                raise storage.MonitorError('request storage budget differs from the frozen root policy')
        elif run_options.get('storage_limits'):
            storage.start(root, run_options['storage_limits'])
        requests = _path(root, ".requests", regular=False)
        with storage.path_mutation(root, requests, kind='directory'):
            requests.mkdir(exist_ok=True)
        # mkdir is the uniqueness check across simultaneous processes, not just
        # the probability of a random ID collision. Never overwrite an old call.
        if request_id is not None:
            require_safe_id('request ID', request_id)
        for _ in range(1 if request_id is not None else 10):
            self.request_id = request_id or "request-" + uuid.uuid4().hex
            self.directory = _path(requests, self.request_id, regular=False)
            try:
                with storage.path_mutation(root, self.directory):
                    self.directory.mkdir()
                break
            except FileExistsError:
                if request_id is not None:
                    raise GymError('request ID already exists; reopen the original request', request_id=request_id)
                continue
        else:
            raise RuntimeError("could not allocate a unique Gym request ID")
        self.lock = threading.RLock()
        self.started_tick = time.monotonic()
        self.item_ticks: dict[int, float] = {}
        created = utc_now()
        self.document = {
            "schema_version": 1, "request_id": self.request_id,
            "batch": copy.deepcopy(dict(batch)), "model_adapter_id": adapter_id,
            "run_options": copy.deepcopy(dict(run_options)), "status": "running",
            "timing": timing(created, created), "feedback": None, "error": None,
            "items": [dict(copy.deepcopy(item), status="queued", trajectory=None, error=None,
                           timing=dict(timing(created), queue_seconds=None)) for item in batch["items"]],
        }
        try:
            self._write()
        except Exception as exc:
            from .types import GymError
            receipt = self.observe_fault(exc, phase='request-persistence', evaluation_status='not-started')
            raise GymError(request_faults.safe_error(exc, 'request-persistence'),
                           request_id=self.request_id, request_fault=receipt) from exc

    @classmethod
    def reopen(cls, root: Path, request_id: str):
        """External-session owner only; its lifetime file lease must be held."""
        value = cls.__new__(cls)
        require_safe_id('request ID', request_id)
        value.request_id = request_id
        value.directory = _path(root, '.requests/' + request_id, regular=False)
        value.document = _document(value.directory, 'request.yaml', 'gym-request')
        value.lock = threading.RLock()
        now, tick = datetime.now().astimezone(), time.monotonic()
        def elapsed(instant):
            return max(0., (now - datetime.fromisoformat(instant.replace('Z', '+00:00'))).total_seconds())
        value.started_tick = tick - elapsed(value.document['timing']['created_at'])
        value.item_ticks = {item['item_index']: tick - elapsed(item['timing']['started_at'])
                            for item in value.document['items'] if item['timing']['started_at']}
        return value

    def _write(self) -> None:
        _path(self.directory, "request.yaml", regular=False)
        with storage.path_mutation(self.directory.parents[1], self.directory / 'request.yaml'):
            atomic_write_yaml(self.directory / "request.yaml", self.document, "gym-request")

    def observe_fault(self, exc, *, phase, item_index=None, evaluation_status='unknown', **identity):
        """Append a small observation independently of mutable request.yaml.

        No Registry/probe/EDA is consulted on this path. Absence of a frozen
        Run is not proof that the selected environment is reference-qualified.
        """
        with self.lock:
            identity = {key: value for key, value in identity.items() if value is not None}
            identity.update(request_id=self.request_id, batch_id=self.document['batch']['batch_id'])
            if item_index is not None:
                item = self.document['items'][item_index]
                identity.update({key: item[key] for key in ('item_index', 'instance_id', 'definition_sha256')})
            with storage.path_mutation(self.directory.parents[1], self.directory / 'faults'):
                return request_faults.observe(exc, self.directory / 'faults', identity=identity,
                    phase=phase, evaluation_status=evaluation_status,
                    private_directory=self.directory / '.state/faults')

    def start_item(self, index: int) -> None:
        with self.lock:
            tick = time.monotonic()
            self.item_ticks[index] = tick
            item = self.document["items"][index]
            item["status"] = "running"
            item["timing"].update(started_at=utc_now(), queue_seconds=tick - self.started_tick)
            self._write()

    def attach(self, index: int, work_id: str, record_id: str | None = None) -> None:
        """Publish existing runtime identities, including a not-yet-sealed Record."""
        with self.lock:
            item = self.document["items"][index]
            if item['status'] in ('completed', 'failed', 'closed'):
                return  # Late immutable retries cannot change the final trajectory.
            item["trajectory"] = {
                "schema_version": 1, "work_id": work_id, "terminal_record_id": record_id,
                "instance_id": item["instance_id"], "definition_sha256": item["definition_sha256"],
            }
            self._write()

    def finish_item(self, index: int, result: dict[str, Any]) -> None:
        with self.lock:
            item = self.document["items"][index]
            if 'selection' in item and item['selection'] != result.get('selection'):
                raise RuntimeError('item already committed another terminal selection')
            if item['status'] not in ('completed', 'failed'):
                item["timing"].update(finished_at=utc_now(),
                                      elapsed_seconds=time.monotonic() - self.item_ticks[index])
            item.update(status="failed" if result.get("error") else "completed",
                        trajectory=make_handle(result),
                        error=copy.deepcopy(result.get("error")))
            result.update(request_id=self.request_id, timing=copy.deepcopy(item["timing"]),
                          trajectory=copy.deepcopy(item["trajectory"]))
            if 'selection' in result:
                item['selection'] = copy.deepcopy(result['selection'])
            self._write()

    def finish(self, feedback: dict[str, Any]) -> None:
        with self.lock:
            self.document["timing"].update(finished_at=utc_now(),
                                           elapsed_seconds=time.monotonic() - self.started_tick)
            feedback.update(request_id=self.request_id, timing=copy.deepcopy(self.document["timing"]))
            path = _path(self.directory, "feedback.yaml", regular=False)
            kind = 'batch-feedback'
            if path.exists():
                saved = _document(self.directory, 'feedback.yaml', kind)
                comparable = lambda x: {k: v for k, v in x.items() if k not in ('timing', 'created_at')}
                if comparable(saved) != comparable(feedback):
                    raise RuntimeError('request Feedback was already published with different results')
                self.document['timing'] = copy.deepcopy(saved['timing'])
                feedback.clear()
                feedback.update(saved)
            else:
                with storage.path_mutation(self.directory.parents[1], path):
                    atomic_write_yaml(path, feedback, kind)
            self.document.update(status="completed", feedback={"path": "feedback.yaml", "sha256": sha256_file(path)})
            self._write()

    def close_context(self) -> None:
        """End admission, not a synthetic item selection or batch Feedback."""
        with self.lock:
            if self.document.get('completion_mode') != 'independent':
                raise RuntimeError('only independent contexts close without terminal selection')
            if self.document['status'] == 'closed':
                self._write()
                return
            if self.document['status'] != 'running':
                raise RuntimeError('cannot close a failed or finalized request context')
            finished, tick = utc_now(), time.monotonic()
            for item in self.document['items']:
                item['status'] = 'closed'
                item['timing'].update(finished_at=finished, elapsed_seconds=tick-self.item_ticks[item['item_index']])
            self.document['timing'].update(finished_at=finished, elapsed_seconds=tick-self.started_tick)
            self.document['status'] = 'closed'
            self._write()

    def fail(self, exc: BaseException) -> None:
        with self.lock:
            receipt = getattr(exc, 'gym_fault', None)
            if receipt is None:
                receipt = self.observe_fault(exc, phase='request')
            # A failure publishing the request index cannot erase Feedback
            # already committed by finish(). Retry that index, not an EDA Run.
            if self.document['status'] in ('completed', 'closed'):
                self._write()
                return
            self.document["timing"].update(finished_at=utc_now(),
                                           elapsed_seconds=time.monotonic() - self.started_tick)
            self.document.update(status="failed", feedback=None, error={"exception_type": type(exc).__name__,
                "text": request_faults.safe_error(exc, 'request'), "request_fault": receipt})
            self._write()


def read_request(request_id: str, root: Path) -> dict[str, Any]:
    """Read a local call and its published Feedback without executing anything.

    A running journal means last observed running, not proof of process liveness.
    No current registry, deployment, model, or EDA installation is consulted.
    """
    require_safe_id("request ID", request_id)
    directory = _path(root.resolve(), f".requests/{request_id}", regular=False)
    document = _document(directory, "request.yaml", "gym-request")
    _identity(document, {"request_id": request_id})
    result = copy.deepcopy(document)
    # Faults survive a failed journal update. They are diagnostics only and
    # cannot make an item/EDA Run terminal or replace a previously saved score.
    result['faults'] = []
    fault_hashes = {}
    fault_dir = _path(directory, 'faults', regular=False)
    if fault_dir.exists():
        for path in sorted(fault_dir.glob('*.json')):
            path = _path(directory, 'faults/' + path.name)
            if path.stat().st_size > 64 * 1024:
                raise RecordStoreError('request fault exceeds size limit')
            fault, digest = PROTOCOL.read_document(path, 'request-fault', max_bytes=64 * 1024)
            fault_hashes[path.name] = digest
            _identity(fault, {'fault_id': path.stem})
            _identity(fault['identity'], {'request_id': request_id, 'batch_id': document['batch']['batch_id']})
            index = fault['identity'].get('item_index')
            if index is not None:
                if type(index) is not int or not 0 <= index < len(document['items']):
                    raise RecordStoreError('request fault item is outside admitted batch')
                _identity(fault['identity'], {key: document['items'][index][key]
                    for key in ('instance_id', 'definition_sha256')})
            result['faults'].append(fault)
    # Indexed receipts pin their small diagnostics, even if the large logs
    # disappeared. Unindexed observations can survive a failed index write.
    for owner in [document, *document['items']]:
        receipt = (owner.get('error') or {}).get('request_fault')
        if receipt and receipt['persisted']:
            if fault_hashes.get(receipt['fault_id'] + '.json') != receipt['sha256']:
                raise RecordStoreError('request fault receipt hash mismatch')
    if document["feedback"] is not None:
        if document["feedback"]["path"] != "feedback.yaml":
            raise RecordStoreError("unexpected request Feedback reference")
        feedback = _referenced(directory, document["feedback"], 'batch-feedback')
        expected = {key: document["batch"][key] for key in
                    ("batch_id", "dataset", "dataset_usage", "split", "batch_index", "eda_scope")}
        _identity(feedback, dict(expected, request_id=request_id, timing=document["timing"],
                                 feedback_options=document["run_options"]["feedback_options"]))
        if len(feedback["items"]) != len(document["items"]):
            raise RecordStoreError("request Feedback item count mismatch")
        for observed, item in zip(feedback["items"], document["items"], strict=True):
            _identity(observed, {key: item[key] for key in
                                ("item_index", "instance_id", "definition_sha256", "timing", "trajectory", "error")})
            if observed.get('selection') != item.get('selection'):
                raise RecordStoreError('request Feedback selection differs from committed item')
            if observed["trajectory"] != make_handle(observed):
                raise RecordStoreError("request Feedback trajectory disagrees with terminal Record")
        result["feedback"] = feedback
    return result


def load_request(request_id: str, *, workspaces_root: str | Path = REPO_ROOT / "workspaces") -> dict[str, Any]:
    """Query last persisted call status/Feedback without a model, Registry or EDA.

    This is an inspection API, not a retry, resume, liveness check, or Agent tool.
    """
    try:
        return read_request(request_id, Path(workspaces_root))
    except (RecordStoreError, RuntimeProtocolError, PROTOCOL.ProtocolValidationError,
            OSError, ValueError, TypeError) as exc:
        raise GymError(f"cannot read request: {exc}", request_id=request_id) from exc
