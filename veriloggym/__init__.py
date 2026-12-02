"""Public API, loaded on demand so pure contracts do not start the runtime."""
from importlib import import_module as _import_module

_EXPORT_MODULES = {
    "CommandModelAdapter": "types",
    "ExternalCompletionSession": "completions",
    "RemoteGymClient": "remote",
    "RemoteGymError": "remote",
    "RemoteWaitTimeout": "remote",
    "Dataset": "dataset",
    "DatasetError": "dataset_registry",
    "DatasetBatch": "types",
    "Gym": "api",
    "GymError": "types",
    "GymRun": "types",
    "VerilogGymDataset": "dataset",
    "load_trajectory": "trajectory",
    "load_request": "request_store",
    "FeedbackClient": "feedback_client",
    "get_feedback_files": "feedback_packages",
    "read_feedback_file": "feedback_packages",
    "collect_feedback_files": "feedback_packages",
}

__all__ = list(_EXPORT_MODULES)


def __getattr__(name):
    module_name = _EXPORT_MODULES.get(name)
    if module_name is None:
        raise AttributeError(f"module {__name__!r} has no attribute {name!r}")
    value = getattr(_import_module(f".{module_name}", __name__), name)
    globals()[name] = value
    return value


def __dir__():
    return sorted(set(globals()) | set(__all__))
