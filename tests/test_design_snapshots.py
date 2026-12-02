"""Regression coverage for multiple immutable snapshots within one Design."""

import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

from veriloggym._runtime import design_snapshots
from veriloggym._runtime import protocol_runtime as runtime


class DesignSnapshotTests(unittest.TestCase):
    def test_explicit_selection_and_legacy_default(self):
        with tempfile.TemporaryDirectory() as temporary:
            design = Path(temporary) / "data/designs/opentitan"
            selected = design / "snapshots/release-a"
            selected.mkdir(parents=True)
            descriptor = {"design_id": "opentitan", "snapshot_id": "release-a"}
            self.assertEqual(design_snapshots.snapshot_directory(design, descriptor), design)
            descriptor["directory"] = "snapshots/release-a"
            self.assertEqual(design_snapshots.snapshot_directory(design, descriptor), selected)

    def test_invalid_or_ambiguous_selection_is_rejected(self):
        with tempfile.TemporaryDirectory() as temporary:
            design = Path(temporary) / "opentitan"
            for directory in ("../nvdla", "/tmp", "snapshots/other", "assets"):
                with self.subTest(directory=directory), self.assertRaises(ValueError):
                    design_snapshots.snapshot_directory(design, {
                        "design_id": "opentitan", "snapshot_id": "release-a",
                        "directory": directory,
                    })
            with self.assertRaises(ValueError):
                design_snapshots.snapshot_directory(design, {
                    "design_id": "nvdla", "snapshot_id": "release-a",
                })

    def test_symlink_snapshot_is_rejected(self):
        with tempfile.TemporaryDirectory() as temporary:
            design = Path(temporary) / "opentitan"
            (design / "snapshots").mkdir(parents=True)
            (design / "snapshots/release-a").symlink_to(temporary, target_is_directory=True)
            with self.assertRaises(ValueError):
                design_snapshots.snapshot_directory(design, {
                    "design_id": "opentitan", "snapshot_id": "release-a",
                    "directory": "snapshots/release-a",
                })

    def test_workspace_reads_pinned_manifest_not_design_root(self):
        with tempfile.TemporaryDirectory() as temporary:
            for prefix in ("designs/opentitan", "designs/opentitan/snapshots/release-a"):
                metadata = {"instance": {"assets_manifest_path": prefix + "/ASSETS_MANIFEST.tsv"}}
                workspace = runtime.WorkspaceContext(Path(temporary), Path(temporary), metadata, repo_root=Path(temporary))
                expected = Path(temporary) / "data" / prefix
                self.assertEqual(workspace.assets_dir, expected / "assets")
                self.assertEqual(workspace.assets_manifest, expected / "ASSETS_MANIFEST.tsv")


if __name__ == "__main__":
    unittest.main()
