#!/usr/bin/env python3
"""Audit/export only reviewed files. Reports contain locations, never secret values."""
from __future__ import annotations

try:
    from _bootstrap import register_script_module
except ModuleNotFoundError:
    from veriloggym._runtime._bootstrap import register_script_module
register_script_module(__name__, __file__)

import argparse
import hashlib
import json
from pathlib import Path, PurePosixPath
import re
import stat
import subprocess
import sys

ROOT = Path(__file__).resolve().parents[1]
INVENTORY = 'release/public-files.txt'
VENDORS = 'release/vendor-manifest.json'
DATA_PLACEHOLDERS = frozenset(f'data/{name}/.gitkeep' for name in ('designs', 'datasets', 'registry'))
FORBIDDEN_PARTS = {'.git', '.private', '.agents', '.codex', '__pycache__', 'instances',
    'assets', 'snapshots', 'imports', 'patches', 'faults', 'workspaces', 'datasets', 'registry', 'tests'}
# Only the reviewed, data-free test suite at the repository root is public;
# maintainer/qualification harnesses under scripts/tests stay local.
PUBLIC_TEST_ROOT = 'tests'
# Trainer- and site-specific integrations stay local; only the generic remote bridge is public.
PUBLIC_INTEGRATIONS = ('scripts/integrations/remote/',)
MAX_BYTES = 2 * 1024 * 1024
RULES = {
    'private-key': re.compile(r'-----BEGIN (?:RSA |EC |OPENSSH |DSA )?PRIVATE KEY-----'),
    'github-token': re.compile(r'\b(?:gh[pousr]_[A-Za-z0-9]{30,}|github_pat_[A-Za-z0-9_]{30,})\b'),
    'cloud-access-key': re.compile(r'\b(?:AKIA|ASIA)[A-Z0-9]{16}\b'),
    'service-token': re.compile(r'\b(?:hf_[A-Za-z0-9]{30,}|sk-[A-Za-z0-9_-]{32,}|xox[baprs]-[A-Za-z0-9-]{20,})\b'),
    'credential-url': re.compile(r'\b(?:https?|ssh)://[^\s/:]+:[^\s/@]+@'),
    'private-home-path': re.compile(r'(?:/(?:home|Users)/|/mnt/[a-zA-Z]/Users/)[A-Za-z0-9_.-]+/'),
    'private-data-path': re.compile(r'/(?:mnt/raid[0-9_\w]*|data/users)/[A-Za-z0-9_.-]+'),
    'license-server': re.compile(r'\b\d{2,5}@[A-Za-z0-9][A-Za-z0-9.-]+\.[A-Za-z]{2,}\b'),
    'literal-credential': re.compile(r'''(?i)\b(?:api[_-]?key|access[_-]?token|password|client[_-]?secret)\b["']?\s*[:=]\s*["'][A-Za-z0-9+/_.=-]{16,}["']'''),
}


def inventory(data):
    names = [line for line in data.decode('utf-8').splitlines() if line and not line.startswith('#')]
    if not names or names != sorted(set(names)):
        raise ValueError('public file list must be nonempty, sorted and unique')
    for name in names:
        path = PurePosixPath(name)
        if (path.is_absolute() or path.as_posix() != name or '..' in path.parts
                or (name.startswith('scripts/integrations/') and not name.startswith(PUBLIC_INTEGRATIONS))
                or (set(path.parts[1:] if path.parts[:1] == (PUBLIC_TEST_ROOT,) else path.parts) & FORBIDDEN_PARTS
                    and name not in DATA_PLACEHOLDERS)
                or (path.parts and path.parts[0] == 'data' and name not in DATA_PLACEHOLDERS)
                or '\\' in name
                or not re.fullmatch(r'[A-Za-z0-9_./-]+', name)
                or path.suffix.lower() in {'.pem', '.key', '.p12', '.pfx', '.parquet', '.pkl', '.pickle', '.db', '.zip', '.gz'}
                or path.name.startswith('.env')):
            raise ValueError('disallowed public path: ' + name)
    for required in ('LICENSE', 'THIRD_PARTY_NOTICES.md', '.gitignore', INVENTORY, VENDORS, *sorted(DATA_PLACEHOLDERS)):
        if required not in names:
            raise ValueError('required release file is missing: ' + required)
    return names


EXCLUDE_HEADER = '# Generated from release/public-files.txt by scripts/prepare_public_release.py --write-ignore.'


def exclude_path(root: Path) -> Path | None:
    """This clone's info/exclude file (also for linked worktrees), or None outside Git."""
    result = subprocess.run(['git', '-C', str(root), 'rev-parse', '--git-path', 'info/exclude'],
                            capture_output=True, text=True)
    if result.returncode != 0:
        return None
    path = Path(result.stdout.strip())
    return path if path.is_absolute() else root / path


def ignore_file(names):
    # Local-only exclude rules for a maintainer working copy that also holds private data.
    # Only reviewed directories are traversed; large local assets stay pruned.
    parents = {p.as_posix() for name in names for p in PurePosixPath(name).parents if str(p) != '.'}
    lines = [EXCLUDE_HEADER,
             '# Local to this clone (info/exclude); unreviewed files stay untracked. Do not use git add -f.', '*']
    lines += ['!/' + name + '/' for name in sorted(parents, key=lambda x: (x.count('/'), x))]
    lines += ['!/' + name for name in names]
    return ('\n'.join(lines) + '\n').encode()


def read_file(root, name):
    selected = root
    for part in PurePosixPath(name).parts:
        selected /= part
        if selected.is_symlink():
            raise ValueError('symbolic public path: ' + name)
    if not stat.S_ISREG(selected.stat().st_mode) or selected.stat().st_size > MAX_BYTES:
        raise ValueError('public file is not bounded and regular: ' + name)
    data = selected.read_bytes()
    if len(data) > MAX_BYTES:
        raise ValueError('public file exceeds size limit: ' + name)
    return data


def scan(files):
    findings = []
    for name, data in files.items():
        if name in DATA_PLACEHOLDERS and data:
            findings.append({'path': name, 'line': 0, 'rule': 'nonempty-data-placeholder'})
        try:
            content = data.decode('utf-8')
        except UnicodeError:
            findings.append({'path': name, 'line': 0, 'rule': 'non-text-file'})
            continue
        if '\x00' in content:
            findings.append({'path': name, 'line': 0, 'rule': 'binary-content'})
        for rule, pattern in RULES.items():
            for match in pattern.finditer(content):
                findings.append({'path': name, 'line': content.count('\n', 0, match.start()) + 1, 'rule': rule})
    return findings


def verify_vendors(files):
    vendors = json.loads(files[VENDORS])
    covered = set()
    for component in vendors['components']:
        if component['license'] != 'Apache-2.0' or component['license_file'] not in files:
            raise ValueError('missing supported vendor license: ' + component['name'])
        if component.get('notice_file') and component['notice_file'] not in files:
            raise ValueError('missing vendor notice: ' + component['name'])
        for name, entry in component['files'].items():
            if name not in files or hashlib.sha256(files[name]).hexdigest() != entry['sha256']:
                raise ValueError('vendor file missing or changed: ' + name)
            covered.add(name)
    if any('native' in PurePosixPath(name).parts and name not in covered for name in files):
        raise ValueError('native source lacks reviewed provenance')
    return vendors


def index_files(root, names, expected_inventory):
    result = subprocess.run(['git', '-C', str(root), 'ls-files', '--stage', '-z'], check=True, capture_output=True)
    files = {}
    for entry in result.stdout.split(b'\0'):
        if not entry:
            continue
        metadata, raw_name = entry.split(b'\t', 1)
        mode, oid, stage = metadata.split()
        name = raw_name.decode('utf-8')
        if name not in names or mode not in (b'100644', b'100755') or stage != b'0':
            raise ValueError('unreviewed or non-regular staged path: ' + name)
        size = int(subprocess.check_output(['git', '-C', str(root), 'cat-file', '-s', oid.decode()]))
        if size > MAX_BYTES:
            raise ValueError('staged file exceeds size limit: ' + name)
        files[name] = subprocess.check_output(['git', '-C', str(root), 'cat-file', 'blob', oid.decode()])
    if set(files) != set(names):
        raise ValueError('index must contain exactly the reviewed public files')
    if files[INVENTORY] != expected_inventory:
        raise ValueError('staged and reviewed public inventories differ')
    return files


def check(files, names):
    findings = scan(files)
    vendors = verify_vendors(files)
    vendor_names = {name for component in vendors['components'] for name in component['files']}
    rows = [{'path': name, 'sha256': hashlib.sha256(files[name]).hexdigest(), 'bytes': len(files[name]),
             'license': 'Apache-2.0' if name in vendor_names else 'MIT'} for name in names]
    return {'schema_version': 1, 'files': rows, 'findings': findings,
            'limitations': ['Pattern scanning does not prove absence of every secret.',
                            'Copyright ownership, employment agreements and patents require separate clearance.']}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--root', type=Path, default=ROOT)
    parser.add_argument('--write-ignore', action='store_true',
                        help="write the allowlist as local exclude rules into this clone's info/exclude")
    parser.add_argument('--check-index', action='store_true', help='inspect staged blobs, not working copies')
    parser.add_argument('--export', type=Path, help='create a new directory with only reviewed source bytes')
    parser.add_argument('--report', type=Path)
    args = parser.parse_args()
    root = args.root.resolve()
    source = read_file(root, INVENTORY)
    names = inventory(source)
    if args.write_ignore:
        if args.check_index:
            parser.error('--write-ignore and --check-index cannot be combined')
        # read_file above never follows inventory links; do not follow an output link either.
        exclude = exclude_path(root)
        if exclude is None:
            raise ValueError('--write-ignore needs a Git working copy')
        if exclude.is_symlink() or exclude.parent.is_symlink():
            raise ValueError('symbolic info/exclude')
        exclude.parent.mkdir(parents=True, exist_ok=True)
        exclude.write_bytes(ignore_file(names))
    else:
        exclude = exclude_path(root)
        if (exclude is not None and exclude.is_file() and exclude.read_text(errors='replace').startswith(EXCLUDE_HEADER)
                and exclude.read_bytes() != ignore_file(names)):
            print('warning: the generated info/exclude is stale; re-run with --write-ignore', file=sys.stderr)
    files = index_files(root, names, source) if args.check_index else {name: read_file(root, name) for name in names}
    report = check(files, names)
    if args.report:
        args.report.parent.mkdir(parents=True, exist_ok=True)
        args.report.write_text(json.dumps(report, indent=2) + '\n')
    print(json.dumps({'files': len(files), 'bytes': sum(map(len, files.values())), 'findings': report['findings']}))
    if report['findings']:
        raise SystemExit(1)
    if args.export:
        destination = args.export.absolute()
        for part in (*reversed(destination.parents), destination):
            if part.is_symlink():
                raise ValueError('symbolic export destination')
        if args.check_index:
            entries = subprocess.check_output(['git', '-C', str(root), 'ls-files', '--stage', '-z'])
            executable_files = {row.split(b'\t', 1)[1].decode('utf-8') for row in entries.split(b'\0')
                                if row.startswith(b'100755 ')}
        else:
            executable_files = {name for name in names if (root / name).stat().st_mode & 0o111}
        destination.mkdir(parents=True, exist_ok=False)
        for name, data in files.items():
            path = destination / name
            path.parent.mkdir(parents=True, exist_ok=True)
            with path.open('xb') as stream:
                stream.write(data)
            # Native shell recipes are static reference data; never executable.
            executable = name in executable_files and 'native' not in PurePosixPath(name).parts
            path.chmod(0o755 if executable else 0o644)
        print(json.dumps({'exported': str(destination)}))


if __name__ == '__main__':
    try:
        main()
    except (OSError, ValueError, subprocess.CalledProcessError) as exc:
        # Exceptions name paths/operations only; never dump file contents or tokens.
        raise SystemExit(f'release check failed: {type(exc).__name__}: {exc}')
