"""Generate runner input tables from the resolved Agent/source binding join.

TSV files are private Runtime artifacts; they are never Instance authoring input.
"""
from __future__ import annotations

try:
    from _bootstrap import register_script_module
except ModuleNotFoundError:
    from veriloggym._runtime._bootstrap import register_script_module
register_script_module(__name__, __file__)

import csv
import io
from pathlib import Path
import stat
import sys
from typing import Any, Sequence

from veriloggym.contracts import validate_relative_path
from veriloggym._runtime.file_io import iter_tree_paths

CANDIDATE_MAP_HEADER = ('candidate_path', 'destination_path', 'role', 'required')


def candidate_scope(value: str) -> tuple[str, bool]:
    """Parse an exact file or a nonempty directory root followed by '/**'."""
    if not isinstance(value, str):
        raise ValueError('candidate path must be a string')
    tree = value.endswith('/**')
    root = value[:-3] if tree else value
    validate_relative_path(root, 'candidate path')
    if any(character in root for character in '*?[]'):
        raise ValueError(f'unsupported candidate wildcard: {value}')
    return root, tree


def candidate_matches(specification: str, path: str) -> bool:
    root, tree = candidate_scope(specification)
    return path.startswith(root + '/') if tree else path == root


def validate_candidate_ranges(paths: Sequence[str], label: str) -> None:
    seen = {}
    for root, path in sorted((candidate_scope(path)[0], path) for path in paths):
        parts = root.split('/')
        for index in range(1, len(parts) + 1):
            ancestor = '/'.join(parts[:index])
            if ancestor in seen:
                raise ValueError(f'overlapping {label}: {seen[ancestor]}, {path}')
        seen[root] = path


def validate_candidate_bindings(files: Sequence[dict[str, Any]]) -> None:
    for entry in files:
        if candidate_scope(entry['candidate_path'])[1] != candidate_scope(entry['destination_path'])[1]:
            raise ValueError('candidate bindings must pair exact files or pair directory/** ranges')
    validate_candidate_ranges([entry['candidate_path'] for entry in files], 'candidate paths')
    validate_candidate_ranges([entry['destination_path'] for entry in files], 'candidate destinations')


def candidate_contract_errors(files: Sequence[dict[str, Any]], actual: set[str]) -> tuple[list[str], list[str]]:
    scopes = [(entry, *candidate_scope(entry['candidate_path'])) for entry in files]
    exact = {root for _, root, tree in scopes if not tree}
    trees = [entry['candidate_path'] for entry, _, tree in scopes if tree]
    missing = []
    for entry, root, tree in scopes:
        present = any(path.startswith(root + '/') for path in actual) if tree else root in actual
        if entry['required'] and not present:
            missing.append(entry['candidate_path'])
    extra = [path for path in actual if path not in exact and not any(candidate_matches(tree, path) for tree in trees)]
    return sorted(missing), sorted(extra)


def candidate_regular_paths(root: Path):
    """Enumerate safe regular files without following links or opening special files."""
    if root.is_symlink() or not root.is_dir():
        raise ValueError(f'candidate root is not a regular directory: {root}')
    for path in iter_tree_paths(root):
        relative = path.relative_to(root).as_posix()
        validate_relative_path(relative, 'candidate path')
        mode = path.lstat().st_mode
        if stat.S_ISREG(mode):
            yield relative
        elif not stat.S_ISDIR(mode):
            raise ValueError(f'candidate entry is symbolic or special: {relative}')


def candidate_map_text(files: Sequence[dict[str, Any]]) -> str:
    if not files:
        raise ValueError('candidate map must have at least one entry')
    validate_candidate_bindings(files)
    output = io.StringIO(newline='')
    writer = csv.writer(output, delimiter='\t', lineterminator='\n', quoting=csv.QUOTE_NONE)
    writer.writerow(CANDIDATE_MAP_HEADER)
    for entry in files:
        if type(entry['required']) is not bool:
            raise ValueError('candidate required must be Boolean')
        strings = [entry[key] for key in CANDIDATE_MAP_HEADER[:3]]
        if any(not isinstance(value, str) or not value or any(c in value for c in '\t\r\n\x00') for value in strings):
            raise ValueError('candidate map values must be nonempty TSV-safe strings')
        writer.writerow([*strings, 'true' if entry['required'] else 'false'])
    return output.getvalue()


def main(argv=None) -> int:
    """Restricted entry point for the existing validate_candidate_map.sh wrapper."""
    args = sys.argv[1:] if argv is None else argv
    if len(args) != 5 or args[0] != 'validate':
        print('usage: definition_files.py validate RUNFILES_DIR CANDIDATE_PATHS_FILE CANDIDATE_MAP TASK_ID', file=sys.stderr)
        return 2
    _, directory, output, mapping, task = args
    try:
        with Path(mapping).open(encoding='utf-8', newline='') as stream:
            reader = csv.DictReader(stream, delimiter='\t')
            if reader.fieldnames != list(CANDIDATE_MAP_HEADER):
                raise ValueError('candidate map has an invalid header')
            files = list(reader)
        for row in files:
            if set(row) != set(CANDIDATE_MAP_HEADER) or row['required'] not in ('true', 'false'):
                raise ValueError('candidate map has an invalid row')
            row['required'] = row['required'] == 'true'
        candidate_map_text(files)
        actual = set(candidate_regular_paths(Path(directory)))
        missing, extra = candidate_contract_errors(files, actual)
        if missing or extra:
            raise ValueError(f'missing required candidates: {missing}; files outside candidate contract: {extra}')
        Path(output).write_text(''.join(path + '\n' for path in sorted(actual)), encoding='utf-8')
        print(f'{task} candidate validation passed ({len(actual)} files).')
        return 0
    except (OSError, ValueError) as exc:
        print(f'{task} candidate validation failed: {exc}', file=sys.stderr)
        return 2


if __name__ == '__main__':
    raise SystemExit(main())
