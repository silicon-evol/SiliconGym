"""Small resource-budget helpers; lifecycle and scoring stay with callers.

Container/rlimit enforcement is hard. Directory, log and free-space samples
are soft guards, not filesystem quotas. No privileged host setup happens here.
"""
from __future__ import annotations

try:
    from veriloggym._runtime._bootstrap import register_script_module
except ModuleNotFoundError:
    pass  # Also mounted as a standalone helper in EDA containers.
else:
    register_script_module(__name__, __file__)

from pathlib import Path
from contextlib import closing
import shutil
import stat

MiB = 1024 ** 2
CANDIDATE_LIMITS = dict(file_bytes=64 * MiB, workspace_bytes=256 * MiB,
                        entries=4096, tmp_bytes=64 * MiB, open_files=256,
                        address_space_bytes=1024 * MiB)
DIFF_INPUT_BYTES = 256 * 1024
DIFF_OUTPUT_BYTES = 256 * 1024
DIFF_SECONDS = 2.0
KEYS = frozenset((*CANDIDATE_LIMITS, 'memory_bytes', 'swap_bytes', 'pids',
                  'log_bytes', 'min_free_bytes'))


class ResourceLimitError(ValueError):
    def __init__(self, failure):
        self.resource_failure = failure
        super().__init__('Resource limit exceeded: ' + failure['key'] + ' (soft guard)')


def resolve(overrides=None, *, defaults=None):
    if overrides is not None and not isinstance(overrides, dict):
        raise ValueError('resource_limits must be a mapping')
    result = {**(defaults or {}), **(overrides or {})}
    if set(result) - KEYS:
        raise ValueError('Unknown resource limit: ' + ', '.join(sorted(set(result) - KEYS)))
    for key, value in result.items():
        minimum = 0 if key in ('swap_bytes', 'min_free_bytes') else 1
        if type(value) is not int or value < minimum:
            raise ValueError(f'{key} must be an integer >= {minimum}')
    if 'swap_bytes' in result and 'memory_bytes' not in result:
        raise ValueError('swap_bytes requires memory_bytes')
    return result


def violation(key, maximum, observed, *, enforcement='soft'):
    return dict(key=key, maximum=maximum, observed=observed, enforcement=enforcement)


def tree_violation(root: Path, limits):
    from veriloggym._runtime.file_io import iter_tree_entries
    total = count = 0
    with closing(iter_tree_entries(root, missing_ok=True)) as entries:
        for entry in entries:
            count += 1
            if 'entries' in limits and count > limits['entries']:
                return violation('entries', limits['entries'], count)
            try:
                metadata = entry.stat(follow_symlinks=False)
            except FileNotFoundError:
                continue  # Live EDA scratch can disappear between samples.
            if not stat.S_ISREG(metadata.st_mode):
                continue
            if 'file_bytes' in limits and metadata.st_size > limits['file_bytes']:
                return violation('file_bytes', limits['file_bytes'], metadata.st_size)
            total += metadata.st_size
            if 'workspace_bytes' in limits and total > limits['workspace_bytes']:
                return violation('workspace_bytes', limits['workspace_bytes'], total)
    return None


def free_space_violation(root, limits):
    minimum = limits.get('min_free_bytes', 0)
    if minimum:
        free = shutil.disk_usage(root).free
        if free < minimum:
            return violation('min_free_bytes', minimum, free)
    return None


def completion_violation(files, limits):
    """Preflight a text candidate before creating any files/directories."""
    paths, total = set(), 0
    for name, content in files.items():
        for path in (Path(name), *Path(name).parents):
            if str(path) != '.':
                paths.add(str(path))
                if 'entries' in limits and len(paths) > limits['entries']:
                    return violation('entries', limits['entries'], len(paths))
        size = sum(len(content[offset:offset + 65536].encode())
                   for offset in range(0, len(content), 65536))
        if 'file_bytes' in limits and size > limits['file_bytes']:
            return violation('file_bytes', limits['file_bytes'], size)
        total += size
        if 'workspace_bytes' in limits and total > limits['workspace_bytes']:
            return violation('workspace_bytes', limits['workspace_bytes'], total)
    return None


def docker_arguments(limits):
    limits = resolve(limits)
    result = []
    for key, flag in (('memory_bytes', '--memory'), ('pids', '--pids-limit')):
        if key in limits:
            result += [flag, str(limits[key])]
    if 'swap_bytes' in limits:
        result += ['--memory-swap', str(limits['memory_bytes'] + limits['swap_bytes'])]
    for key, flag in (('file_bytes', 'fsize'), ('open_files', 'nofile')):
        if key in limits:
            result += ['--ulimit', f'{flag}={limits[key]}:{limits[key]}']
    if 'tmp_bytes' in limits:
        result += ['--tmpfs', f"/tmp:rw,exec,size={limits['tmp_bytes']}"]
    return result


def apply_process_limits(limits):
    """Called only in an exec helper, never in the supervising interpreter."""
    import resource
    for key, kind in (('address_space_bytes', resource.RLIMIT_AS),
                      ('file_bytes', resource.RLIMIT_FSIZE),
                      ('open_files', resource.RLIMIT_NOFILE)):
        if key in limits:
            _, hard = resource.getrlimit(kind)
            maximum = limits[key] if hard == resource.RLIM_INFINITY else min(hard, limits[key])
            resource.setrlimit(kind, (maximum, maximum))
    resource.setrlimit(resource.RLIMIT_CORE, (0, 0))


def process_arguments(command, limits):
    # prlimit changes only the child. No preexec_fn in multithreaded callers.
    if not command or not shutil.which(command[0]):
        raise OSError('candidate command executable is unavailable')
    executable = shutil.which('prlimit')
    if not executable:
        raise OSError('prlimit is required for candidate process limits')
    result = [executable, '--core=0:0']
    for key, flag in (('address_space_bytes', 'as'), ('file_bytes', 'fsize'),
                      ('open_files', 'nofile')):
        if key in limits:
            result += [f'--{flag}={limits[key]}:{limits[key]}']
    return [*result, '--', *command]
