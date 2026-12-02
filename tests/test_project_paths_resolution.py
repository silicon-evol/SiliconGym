"""Scoped resolution and string-relative logical paths equal the old pathlib code."""
import os
from pathlib import Path
import tempfile
import unittest

from veriloggym._runtime import project_paths


def reference_logical_path(path, *, repo_root, selected_data_root=None):
    """The previous implementation, verbatim semantics (unscoped pathlib)."""
    physical = path.resolve()
    repository = repo_root.resolve()
    data = (selected_data_root or repository / "data").resolve()
    try:
        relative = physical.relative_to(data)
    except ValueError:
        try:
            relative = physical.relative_to(repository)
        except ValueError as exc:
            raise project_paths.ProjectPathError(
                f"path is outside the SiliconGym repository and data roots: {path}") from exc
    value = relative.as_posix()
    project_paths._safe_logical(value)
    return value


def outcome(function, *args, **kwargs):
    try:
        return ('ok', function(*args, **kwargs))
    except project_paths.ProjectPathError as exc:
        return ('error', str(exc))


class ScopedResolutionTests(unittest.TestCase):
    def setUp(self):
        temporary = tempfile.TemporaryDirectory(prefix='vg-paths-')
        self.addCleanup(temporary.cleanup)
        base = Path(temporary.name)
        self.repo = base / 'repo'
        (self.repo / 'scripts').mkdir(parents=True)
        (self.repo / 'scripts/tool.py').write_text('x')
        storage = base / 'storage'
        (storage / 'designs/a/b').mkdir(parents=True)
        (storage / 'designs/a/b/file.yaml').write_text('x')
        (storage / 'shared').mkdir()
        os.symlink(storage, self.repo / 'data')                       # symbolic data root
        os.symlink(storage / 'designs/a', self.repo / 'scripts/linked')  # symlink mid-path
        os.symlink(base / 'outside', self.repo / 'scripts/escape')     # dangling escape
        (base / 'outside').mkdir()
        (base / 'outside/secret').write_text('x')
        os.symlink('../scripts/tool.py', self.repo / 'scripts/relative-link')
        self.paths = [self.repo / 'scripts/tool.py', self.repo / 'data/designs/a/b/file.yaml',
                      self.repo / 'scripts/linked/b/file.yaml', self.repo / 'scripts/escape/secret',
                      self.repo / 'scripts/relative-link', self.repo / 'scripts/missing/child',
                      self.repo / 'data', self.repo, self.repo / 'scripts/../scripts/tool.py',
                      base / 'outside/secret', storage / 'designs/a/b/file.yaml', Path('/')]

    def test_same_results_and_errors_unscoped_and_scoped(self):
        for path in self.paths:
            expected = outcome(reference_logical_path, path, repo_root=self.repo)
            self.assertEqual(outcome(project_paths.logical_path, path, repo_root=self.repo), expected, path)
            with project_paths.resolution_scope():
                for _ in range(2):  # Memoized second lookup too.
                    self.assertEqual(outcome(project_paths.logical_path, path, repo_root=self.repo), expected, path)

    def test_scoped_resolve_matches_path_resolve(self):
        with project_paths.resolution_scope():
            for path in self.paths:
                self.assertEqual(project_paths._resolve(path), path.resolve(), path)
        self.assertEqual(project_paths.resolve_logical_path('designs/a/b/file.yaml', repo_root=self.repo),
                         (self.repo / 'data').resolve() / 'designs/a/b/file.yaml')

    def test_scope_is_not_retained_after_a_check(self):
        with project_paths.resolution_scope():
            project_paths.logical_path(self.repo / 'scripts/linked/b/file.yaml', repo_root=self.repo)
        # Retarget a symlink between checks: the next (unscoped or new) check sees it.
        os.unlink(self.repo / 'scripts/linked')
        os.symlink(self.repo.parent / 'outside', self.repo / 'scripts/linked')
        with project_paths.resolution_scope():
            self.assertEqual(outcome(project_paths.logical_path, self.repo / 'scripts/linked/secret', repo_root=self.repo),
                             outcome(reference_logical_path, self.repo / 'scripts/linked/secret', repo_root=self.repo))
            self.assertEqual(outcome(project_paths.logical_path, self.repo / 'scripts/linked/secret', repo_root=self.repo)[0],
                             'error')


if __name__ == '__main__':
    unittest.main()
