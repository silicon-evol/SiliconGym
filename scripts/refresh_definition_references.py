#!/usr/bin/env python3
"""Review content-pin changes for explicitly selected, new-format Instances.

Print an apply_patch patch, or explicitly apply the deterministic pin refresh.
Never rewrite a Qualification, Dataset, or Record.
This is a maintainer command after intentional edits, not admission-time repair.
"""
from __future__ import annotations

try:
    from _bootstrap import register_script_module
except ModuleNotFoundError:
    from veriloggym._runtime._bootstrap import register_script_module
register_script_module(__name__, __file__)

import argparse
import difflib
import hashlib
from pathlib import Path

from veriloggym._runtime import project_paths
from veriloggym._runtime import validate_protocol_schema as protocol
import yaml

ROOT = Path(__file__).resolve().parents[1]


def refresh(paths: list[Path], root: Path = ROOT) -> dict[Path, str]:
    changes: dict[Path, str] = {}
    visited, active = set(), set()

    def content(path):
        return changes[path].encode() if path in changes else path.read_bytes()

    def walk(value):
        if isinstance(value, dict):
            for child in value.values():
                walk(child)
            if set(value) == {'id', 'path', 'sha256'}:
                path = project_paths.resolve_logical_path(value['path'], repo_root=root)
                if path.is_symlink() or not path.is_file():
                    raise ValueError(f'Cannot repin missing/symbolic input: {path}')
                visit(path)
                value['sha256'] = hashlib.sha256(content(path)).hexdigest()
        elif isinstance(value, list):
            for item in value:
                walk(item)

    def visit(path):
        if path in active:
            raise ValueError(f'Definition reference cycle: {path}')
        if path in visited:
            return
        visited.add(path)
        logical = project_paths.logical_path(path, repo_root=root)
        # Do not interpret upstream assets, snapshots, runtime/certificate data,
        # or arbitrary dependency YAML as an authoring definition.
        if (path.suffix != '.yaml' or not logical.startswith(('designs/', 'shared/'))
                or any(part in ('assets', 'snapshots') for part in Path(logical).parts)):
            return
        document = protocol._load_document(path)
        if not isinstance(document, dict) or 'schema_version' not in document:
            return
        if set(document) == {'schema_version', 'source'}:
            # Provenance metadata is not a recursively executable definition.
            return
        active.add(path)
        before = yaml.safe_dump(document, sort_keys=False, allow_unicode=True)
        walk(document)
        # Accepted producer hashes are cross-checked against this Instance's
        # Configuration registry, not guessed from a global ID search.
        if 'accepted_artifact_inputs' in document:
            owner = path.parent.parent
            plan_path = owner / 'evaluation-plan.yaml'
            if not plan_path.is_file():
                raise ValueError(f'Cannot resolve accepted Artifact pins at {path}')
            plan = protocol._load_document(plan_path)
            by_id = {ref['id']: ref for ref in plan['configurations']}
            for accepted in document['accepted_artifact_inputs']:
                ref = by_id[accepted['configuration_id']]
                source = project_paths.resolve_logical_path(ref['path'], repo_root=root)
                visit(source)
                accepted['configuration_sha256'] = hashlib.sha256(content(source)).hexdigest()
        after = yaml.safe_dump(document, sort_keys=False, allow_unicode=True)
        if before != after:
            changes[path] = after
        active.remove(path)

    for path in paths:
        visit(path.resolve())
    return changes


def patch(changes: dict[Path, str]) -> str:
    lines = ['*** Begin Patch\n']
    for path, text in sorted(changes.items()):
        lines.append(f'*** Update File: {path}\n')
        diff = list(difflib.unified_diff(path.read_text().splitlines(True), text.splitlines(True)))
        lines.extend('@@\n' if line.startswith('@@') else line for line in diff[2:])
    lines.append('*** End Patch\n')
    return ''.join(lines)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('instances', type=Path, nargs='+', help='Explicit instance.yaml paths')
    parser.add_argument('--check', action='store_true', help='Report stale pins without producing a patch')
    parser.add_argument('--apply', action='store_true', help='Apply mechanical content-pin updates after review')
    args = parser.parse_args()
    if args.check and args.apply:
        parser.error('--check and --apply are mutually exclusive')
    changes = refresh(args.instances)
    if args.check:
        for path in changes:
            print(path.relative_to(ROOT))
        return int(bool(changes))
    if args.apply:
        from veriloggym._runtime.file_io import atomic_write_bytes
        for path, text in changes.items():
            atomic_write_bytes(path, text.encode('utf-8'))
        print(f'Updated content pins in {len(changes)} authoring files; no runtime evidence changed.')
        return 0
    print(patch(changes), end='')
    return 0


if __name__ == '__main__':
    raise SystemExit(main())
