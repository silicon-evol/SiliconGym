"""Fail closed on accidental staged secrets, local data and symbolic links."""
import hashlib
import io
from contextlib import redirect_stdout
import json
from pathlib import Path
import subprocess
import tempfile
import unittest
from unittest.mock import patch

from veriloggym._runtime import prepare_public_release as release


def fixture(root):
    files = {'LICENSE': b'license fixture', 'THIRD_PARTY_NOTICES.md': b'notice fixture',
             '.gitignore': b'', release.INVENTORY: b'', release.VENDORS: b'{"components": []}',
             'scripts/example.py': b'print("fixture")\n'}
    files.update({name: b'' for name in release.DATA_PLACEHOLDERS})
    names = sorted(files)
    files[release.INVENTORY] = ('\n'.join(names) + '\n').encode()
    files['.gitignore'] = release.ignore_file(names)
    for name, content in files.items():
        target = root / name
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_bytes(content)
    return names, files


class PublicReleaseTests(unittest.TestCase):
    def test_reject_private_paths_and_symlink_ancestors(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            names, files = fixture(root)
            for private in ('data/designs/demo/tasks/rtl/instances/case/instance.yaml',
                            '.private/key.txt', 'data/designs/demo/assets/rtl.v', '../outside.py'):
                data = ('\n'.join(sorted([*names, private])) + '\n').encode()
                with self.assertRaises(ValueError):
                    release.inventory(data)
            (root / 'scripts/example.py').unlink()
            (root / 'scripts').rmdir()
            (root / 'scripts').symlink_to(root / 'release', target_is_directory=True)
            with self.assertRaises(ValueError):
                release.read_file(root, 'scripts/public-files.txt')

    def test_only_the_root_test_suite_is_public(self):
        with tempfile.TemporaryDirectory() as tmp:
            names, _ = fixture(Path(tmp))
            accepted = ('tests/test_example.py', 'tests/__init__.py')
            self.assertEqual(release.inventory(('\n'.join(sorted([*names, *accepted])) + '\n').encode()),
                             sorted([*names, *accepted]))
            for rejected in ('scripts/tests/test_example.py', 'tests/data/registry/index.tsv',
                             'veriloggym/tests/test_example.py'):
                with self.subTest(path=rejected), self.assertRaises(ValueError):
                    release.inventory(('\n'.join(sorted([*names, rejected])) + '\n').encode())

    def test_write_ignore_uses_the_clone_local_exclude_file(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            names, files = fixture(root)
            subprocess.run(['git', 'init', '-q', str(root)], check=True)
            with patch('sys.argv', ['prepare_public_release', '--root', str(root), '--write-ignore']), \
                    redirect_stdout(io.StringIO()):
                release.main()
            self.assertEqual((root / '.git/info/exclude').read_bytes(), release.ignore_file(names))
            self.assertEqual((root / '.gitignore').read_bytes(), files['.gitignore'])
            (root / 'private.txt').write_text('local only')
            status = subprocess.run(['git', '-C', str(root), 'status', '--porcelain', '--untracked-files=all'],
                                    check=True, capture_output=True, text=True).stdout
            self.assertNotIn('private.txt', status)
            self.assertIn('scripts/example.py', status)

    def test_data_tree_accepts_only_empty_named_placeholders(self):
        with tempfile.TemporaryDirectory() as tmp:
            names, files = fixture(Path(tmp))
            self.assertEqual(release.inventory(files[release.INVENTORY]), names)
            for extra in ('data/designs/demo/runner.py', 'data/datasets/dataset.yaml',
                          'data/registry/index.tsv', 'data/design/.gitkeep',
                          'data/designs/demo/.gitkeep', 'data/README.md'):
                with self.subTest(path=extra), self.assertRaises(ValueError):
                    release.inventory(('\n'.join(sorted([*names, extra])) + '\n').encode())
            for marker in release.DATA_PLACEHOLDERS:
                with self.subTest(marker=marker):
                    with self.assertRaisesRegex(ValueError, 'required release file'):
                        release.inventory(('\n'.join(name for name in names if name != marker) + '\n').encode())
                    findings = release.check({**files, marker: b'local payload'}, names)['findings']
                    self.assertIn({'path': marker, 'line': 0, 'rule': 'nonempty-data-placeholder'}, findings)

    def test_export_keeps_local_data_and_publishes_only_placeholders(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp) / 'source'
            root.mkdir()
            fixture(root)
            local_files = {'data/designs/demo/runner.py': b'local adapter',
                           'data/datasets/demo.yaml': b'local dataset',
                           'data/registry/index.tsv': b'local index'}
            for name, data in local_files.items():
                path = root / name
                path.parent.mkdir(parents=True, exist_ok=True)
                path.write_bytes(data)
            destination = Path(tmp) / 'export'
            with patch('sys.argv', ['prepare_public_release', '--root', str(root), '--export', str(destination)]), redirect_stdout(io.StringIO()):
                release.main()
            exported = {p.relative_to(destination).as_posix(): p.read_bytes()
                        for p in (destination / 'data').rglob('*') if p.is_file()}
            self.assertEqual(exported, {name: b'' for name in release.DATA_PLACEHOLDERS})
            for name, data in local_files.items():
                self.assertEqual((root / name).read_bytes(), data)

    def test_index_scan_uses_staged_bytes_and_rejects_force_added_files(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            names, files = fixture(root)
            subprocess.run(['git', 'init', '-q', str(root)], check=True)
            def git(*args):
                return subprocess.run(['git', '-C', str(root), *args], check=True, capture_output=True)
            (root / 'private.txt').write_text('local only')
            (root / 'scripts/unknown.txt').write_text('unreviewed source')
            git('add', '.')
            actual = release.index_files(root, names, files[release.INVENTORY])
            self.assertEqual(set(actual), set(names))
            self.assertEqual(release.check(actual, names)['findings'], [])
            # Construct synthetic credentials at runtime; the test source itself
            # contains no credential-looking literal to suppress in the scanner.
            (root / 'scripts/example.py').write_text('gh' + 'p_' + 'A' * 36)
            git('add', 'scripts/example.py')
            (root / 'scripts/example.py').write_bytes(files['scripts/example.py'])
            findings = release.check(release.index_files(root, names, files[release.INVENTORY]), names)['findings']
            self.assertEqual(findings, [{'path': 'scripts/example.py', 'line': 1, 'rule': 'github-token'}])
            git('add', '-f', 'private.txt')
            with self.assertRaises(ValueError):
                release.index_files(root, names, files[release.INVENTORY])

    def test_export_preserves_executable_source_and_never_overwrites(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp) / 'source'
            root.mkdir()
            names, files = fixture(root)
            (root / 'scripts/example.py').chmod(0o755)
            destination = Path(tmp) / 'export'
            arguments = ['prepare_public_release', '--root', str(root), '--export', str(destination)]
            with patch('sys.argv', arguments), redirect_stdout(io.StringIO()):
                release.main()
                with self.assertRaises(FileExistsError):
                    release.main()
            self.assertEqual({p.relative_to(destination).as_posix() for p in destination.rglob('*') if p.is_file()}, set(names))
            self.assertTrue((destination / 'scripts/example.py').stat().st_mode & 0o111)
            self.assertEqual((destination / 'scripts/example.py').read_bytes(), files['scripts/example.py'])

    def test_changed_vendor_bytes_are_rejected(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            names, files = fixture(root)
            vendor = 'scripts/native/fixture.py'
            files[vendor] = b'original upstream bytes'
            files[release.VENDORS] = json.dumps({'components': [{'name': 'fixture',
                'license': 'Apache-2.0', 'license_file': 'LICENSE', 'files': {
                    vendor: {'sha256': hashlib.sha256(files[vendor]).hexdigest()}}}]}).encode()
            release.verify_vendors(files)
            files[vendor] = b'changed bytes'
            with self.assertRaises(ValueError):
                release.verify_vendors(files)


if __name__ == '__main__':
    unittest.main()
