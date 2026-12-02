"""Portable logical references across benchmark-data and runtime namespaces."""

from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

from veriloggym._runtime import project_paths


class ProjectPathTests(unittest.TestCase):
    def test_data_namespaces_and_core_namespaces_have_explicit_roots(self) -> None:
        repository = Path("/tmp/veriloggym-path-tests/repository")
        for name in ("designs", "registry", "datasets", "shared"):
            with self.subTest(name=name):
                logical = f"{name}/example/file.yaml"
                physical = repository / "data" / logical
                self.assertEqual(
                    project_paths.resolve_logical_path(logical, repo_root=repository),
                    physical,
                )
                self.assertEqual(project_paths.logical_path(physical, repo_root=repository), logical)
        self.assertEqual(
            project_paths.resolve_logical_path("scripts/runner.py", repo_root=repository),
            repository / "scripts/runner.py",
        )

    def test_relocated_data_root_preserves_serialized_reference(self) -> None:
        repository = Path("/tmp/veriloggym-path-tests/repository")
        relocated = Path("/tmp/veriloggym-path-tests/relocated")
        reference = "designs/OpenTitan/subdesigns/ASCON/instance.yaml"
        options = {"repo_root": repository, "selected_data_root": relocated}
        resolved = project_paths.resolve_logical_path(reference, **options)
        self.assertEqual(resolved, relocated / reference)
        self.assertEqual(project_paths.logical_path(resolved, **options), reference)

    def test_each_selected_root_is_resolved_once(self) -> None:
        repository = Path('/tmp/veriloggym-path-tests/repository')
        original = Path.resolve
        calls = []
        def resolved(path, *args, **kwargs):
            calls.append(path)
            return original(path, *args, **kwargs)
        with patch.object(Path, 'resolve', resolved):
            project_paths.resolve_logical_path('designs/unit/file', repo_root=repository)
        self.assertEqual(calls, [repository, repository / 'data'])
        calls.clear()
        with patch.object(Path, 'resolve', resolved):
            project_paths.resolve_logical_path('scripts/runner.py', repo_root=repository)
        self.assertEqual(calls, [repository])

    def test_symbolic_roots_are_rechecked_after_relocation(self) -> None:
        with tempfile.TemporaryDirectory(prefix='vg-path-roots-') as directory:
            root = Path(directory)
            repository = root / 'repository'
            repository.mkdir()
            alias = root / 'alias'
            alias.symlink_to(repository, target_is_directory=True)
            first, second = root / 'first', root / 'second'
            first.mkdir()
            second.mkdir()
            data = repository / 'data'
            data.symlink_to(first, target_is_directory=True)
            reference = 'designs/unit/file'
            self.assertEqual(project_paths.resolve_logical_path(reference, repo_root=alias), first / reference)
            data.unlink()
            data.symlink_to(second, target_is_directory=True)
            self.assertEqual(project_paths.resolve_logical_path(reference, repo_root=alias), second / reference)
            self.assertEqual(project_paths.logical_path(second / reference, repo_root=alias), reference)

    def test_unsafe_or_noncanonical_logical_paths_are_rejected(self) -> None:
        for value in ("", ".", "/etc/passwd", "../designs/x", "designs/../x",
                      "designs//x", "designs/./x", "designs\\x", "designs/x\x00"):
            with self.subTest(value=value):
                with self.assertRaises(project_paths.ProjectPathError):
                    project_paths.resolve_logical_path(value)


if __name__ == "__main__":
    unittest.main()
