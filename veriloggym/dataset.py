"""Dataset admission, deterministic sampling and optional local HF views.

Reading or sampling a Dataset does not create a Gym, Record or EDA execution.
Only the convenience __call__ delegates to the orchestration layer.
"""
from __future__ import annotations

import copy
import hashlib
import json
from pathlib import Path
from typing import Any, TYPE_CHECKING

from veriloggym._runtime import validate_protocol_schema as PROTOCOL
from veriloggym._runtime.project_paths import REPO_ROOT
from . import dataset_registry
from veriloggym._runtime import project_paths
from .types import CommandModelAdapter, DatasetBatch, GymError
from . import eda_config as dataset_eda_config
if TYPE_CHECKING:
    from .api import Gym

SPLIT_ORDER = dataset_registry.SPLIT_ORDER

def _stable_rank(seed: int, namespace: str, value: str) -> bytes:
    payload = f"veriloggym-facade-v1\0{seed}\0{namespace}\0{value}".encode("utf-8")
    return hashlib.sha256(payload).digest()



class VerilogGymDataset:
    """Load a resolved Dataset and provide the dataset-like Gym entry point.

    ``sample`` returns a deterministic batch without executing a model or EDA.
    Calling the object delegates to ``Gym.run`` and returns ordered Feedback.
    This is not a Hugging Face ``datasets.Dataset``. The optional, explicit
    ``to_hf``/``export_hf``/``from_hf`` bridge only handles local data views.

    Optional ``eda_config`` selects per-Instance EDA Configurations from a
    sidecar YAML. Relative paths start at the Dataset directory; file entries
    inside the sidecar start at its own directory. Contents freeze at load.
    """

    def __init__(
        self,
        path: str | Path,
        *,
        registry_path: str | Path | None = None,
        qualification_index_path: str | Path | None = None,
        eda_config: str | Path | None = None,
    ) -> None:
        source = Path(path)
        if not source.is_absolute():
            source = project_paths.resolve_logical_path(
                source.as_posix(), repo_root=REPO_ROOT
            )
        source = source.resolve()
        if not source.is_file() or source.is_symlink():
            raise GymError(f"resolved Dataset is not a regular file: {source}")
        resolved_registry_path: Path | None = None
        if registry_path is not None:
            resolved_registry_path = Path(registry_path)
            if not resolved_registry_path.is_absolute():
                resolved_registry_path = project_paths.resolve_logical_path(
                    resolved_registry_path.as_posix(), repo_root=REPO_ROOT
                )
        resolved_qualification_index_path: Path | None = None
        if qualification_index_path is not None:
            resolved_qualification_index_path = Path(qualification_index_path)
            if not resolved_qualification_index_path.is_absolute():
                resolved_qualification_index_path = project_paths.resolve_logical_path(
                    resolved_qualification_index_path.as_posix(), repo_root=REPO_ROOT
                )
        registry = dataset_registry.DatasetRegistry(
            REPO_ROOT,
            resolved_registry_path,
            resolved_qualification_index_path,
        )
        try:
            document, digest = PROTOCOL.read_document(source)
            dataset_registry.validate_resolved_dataset(document, registry)
        except (
            dataset_registry.DatasetError,
            PROTOCOL.ProtocolValidationError,
            OSError,
        ) as exc:
            raise GymError(f"invalid resolved Dataset: {exc}") from exc
        self.path = source
        self.sha256 = digest
        self._document = document
        # The resolved document is private; public access returns a deep copy.
        # Preserve its entries (and original selection order), but build the
        # membership lookup once instead of once per remote group open.
        # require_instance still checks admission/proofs on every selection.
        self._split_membership = {
            split: {item['id']: item for item in entries}
            for split, entries in document['splits'].items()
        }
        self._registry = registry
        self._eda_config = (
            None if eda_config is None else dataset_eda_config.load(eda_config, source, document)
        )

    @property
    def dataset_id(self) -> str:
        return self._document["dataset_id"]

    @property
    def document(self) -> dict[str, Any]:
        return copy.deepcopy(self._document)

    def agent_files(self, instance_id: str) -> dict[str, str]:
        """The files a model sees for one member Instance, as ``{"/task/<path>": text}``.

        Only the Instance's declared Agent files are read, each checked against
        its pinned hash in the current definition; hidden reference files are
        never opened. Sampling a batch or opening a session is not required.
        """
        if not any(instance_id in members for members in self._split_membership.values()):
            raise GymError(f"Instance is not a member of this Dataset: {instance_id}")
        from veriloggym._runtime import instance_definition
        entry = self._registry.instances[instance_id]
        instance_dir = project_paths.resolve_logical_path(entry.directory, repo_root=self._registry.root)
        manifest = instance_definition._build_entry(self._registry.root, instance_dir / "instance.yaml").instance
        prefix = f"{entry.directory}/agent-files/"
        files = {}
        for reference in manifest["agent_files"]:
            if not reference["path"].startswith(prefix):
                raise GymError(f"Agent file is outside this Instance's agent-files: {reference['id']}")
            relative = reference["path"][len(prefix):]
            data = (instance_dir / "agent-files" / relative).read_bytes()
            if hashlib.sha256(data).hexdigest() != reference["sha256"]:
                raise GymError(f"declared Agent file changed: {reference['id']}")
            files["/task/" + relative] = data.decode("utf-8")
        return files

    @staticmethod
    def _hf_call(name: str, *args: Any, **kwargs: Any) -> Any:
        # Optional imports do not make HF a dependency of ordinary Gym usage.
        from . import hf_bridge
        try:
            return getattr(hf_bridge, name)(*args, **kwargs)
        except GymError:
            raise
        except Exception as exc:
            raise GymError(f"HF {name} failed: {exc}") from exc

    def to_hf(self) -> Any:
        """Return an in-memory public DatasetDict; never sample or execute EDA."""
        return self._hf_call("to_hf", self)

    def validate_hf(self, view: Any) -> dict[str, Any]:
        """Check an entire public view against this Dataset and live definitions."""
        return self._hf_call("validate_hf", self, view)

    def export_hf(self, directory: str | Path) -> Path:
        """Write a new local Parquet view plus unchanged YAML and integrity manifest."""
        return self._hf_call("export_hf", self, directory)

    @classmethod
    def from_hf(cls, directory: str | Path, *, expected_manifest_sha256: str | None = None,
                registry_path: str | Path | None = None,
                qualification_index_path: str | Path | None = None) -> VerilogGymDataset:
        """Re-admit a local HF export; source/EDA environments must already exist."""
        return cls._hf_call("from_hf", directory, cls,
                            expected_manifest_sha256=expected_manifest_sha256,
                            registry_path=registry_path, qualification_index_path=qualification_index_path)

    def sample(
        self,
        *,
        split: str,
        batch_size: int,
        seed: int,
        batch_index: int = 0,
    ) -> DatasetBatch:
        if split not in SPLIT_ORDER or split not in self._document["splits"]:
            raise GymError(f"Dataset has no requested split: {split}")
        if not isinstance(batch_size, int) or isinstance(batch_size, bool) or batch_size < 1:
            raise GymError("batch_size must be a positive integer")
        if not isinstance(seed, int) or isinstance(seed, bool) or not 0 <= seed <= 2**63 - 1:
            raise GymError("sampling seed must be an integer between 0 and 2^63-1")
        if (
            not isinstance(batch_index, int)
            or isinstance(batch_index, bool)
            or batch_index < 0
        ):
            raise GymError("batch_index must be a nonnegative integer")

        entries = sorted(
            self._document["splits"][split],
            key=lambda entry: (
                _stable_rank(
                    seed,
                    f"sample\0{self.sha256}\0{split}",
                    entry["id"],
                ),
                entry["id"],
            ),
        )
        start = batch_index * batch_size
        selected = entries[start : start + batch_size]
        if not selected:
            raise GymError(
                f"batch_index={batch_index} is beyond split {split} with "
                f"{len(entries)} Instances"
            )
        return self._make_batch(split, selected, batch_index, batch_size, seed)

    def select(self, *, split: str, instance_ids: list[str] | tuple[str, ...],
               batch_index: int = 0) -> DatasetBatch:
        """Admit a trainer-selected order, without sampling or starting EDA.

        Each ID must belong to this split; duplicates require separate sampling
        occurrences/sessions, not a duplicate-ID batch. Ordinary ``sample``
        behavior and existing batch identities are unchanged.
        """
        if split not in self._document['splits']:
            raise GymError('Dataset has no requested split: ' + str(split))
        if not isinstance(instance_ids, (list, tuple)) or not instance_ids or any(not isinstance(i, str) for i in instance_ids):
            raise GymError('instance_ids must be a nonempty ordered list of IDs')
        if len(set(instance_ids)) != len(instance_ids):
            raise GymError('duplicate Instances require separate occurrences')
        if type(batch_index) is not int or batch_index < 0:
            raise GymError('batch_index must be a nonnegative integer')
        membership = self._split_membership[split]
        selected = []
        for identity in instance_ids:
            if identity not in membership:
                raise GymError('Instance is outside this Dataset split: ' + identity)
            definition = membership[identity]
            try:
                self._registry.require_instance(identity, tuple(self._document['eda_scope']), self._document['usage'],
                    definition_sha256=definition['definition_sha256'])
            except dataset_registry.DatasetError as exc:
                raise GymError('ordered batch admission failed: ' + str(exc)) from exc
            selected.append(definition)
        return self._make_batch(split, selected, batch_index, len(selected), None, selection_mode='ordered')

    def _make_batch(self, split, selected, batch_index, batch_size, seed, *, selection_mode=None):
        selection_identity = {} if selection_mode is None else {'selection_mode': selection_mode}
        identity_payload = json.dumps(
            {
                "dataset_id": self.dataset_id,
                "dataset_sha256": self.sha256,
                "dataset_usage": self._document["usage"],
                "split": split,
                "batch_index": batch_index,
                "batch_size": batch_size,
                "seed": seed,
                "instances": [
                    [entry["id"], entry["definition_sha256"]] for entry in selected
                ],
                **selection_identity,
            },
            ensure_ascii=False,
            sort_keys=True,
            separators=(",", ":"),
        ).encode("utf-8")
        batch_id = "batch-" + hashlib.sha256(identity_payload).hexdigest()[:24]
        document = {
            "schema_version": 1,
            "batch_id": batch_id,
            "dataset": {"id": self.dataset_id, "sha256": self.sha256},
            "dataset_usage": self._document["usage"],
            "split": split,
            "batch_index": batch_index,
            "sampling_seed": seed,
            **selection_identity,
            "requested_batch_size": batch_size,
            "replacement": False,
            "eda_scope": list(self._document["eda_scope"]),
            "items": [
                {
                    "item_index": item_index,
                    "instance_id": entry["id"],
                    "definition_sha256": entry["definition_sha256"],
                }
                for item_index, entry in enumerate(selected)
            ],
        }
        selection = dataset_eda_config.for_items(self._eda_config, document["items"])
        if selection is not None:
            document["eda_config"] = selection
        try:
            PROTOCOL.validate_document("dataset-batch", document)
        except PROTOCOL.ProtocolValidationError as exc:  # pragma: no cover
            raise GymError(f"internal Dataset batch validation failed: {exc}") from exc
        return DatasetBatch(document)

    def __call__(
        self,
        model: CommandModelAdapter,
        *,
        split: str,
        batch_size: int,
        seed: int,
        batch_index: int = 0,
        gym: Gym | None = None,
        **run_options: Any,
    ) -> dict[str, Any]:
        """Sample one batch and run it through the same lifecycle as ``Gym.run``.

        ``jobs`` limits concurrent batch items, capped at the actual sample size
        (not multiplied by ``batch_size``). Each item advances its own rounds;
        this call waits for the whole batch and returns items in sample order.
        See ``Gym.run`` for ``operation_jobs`` and other execution options.
        """
        batch = self.sample(
            split=split,
            batch_size=batch_size,
            seed=seed,
            batch_index=batch_index,
        )
        from .api import Gym

        selected_gym = gym or Gym(registry=self._registry)
        return selected_gym.run(model=model, batch=batch, **run_options).feedback


# Historical public name; a true alias, not a second sampler.
Dataset = VerilogGymDataset
