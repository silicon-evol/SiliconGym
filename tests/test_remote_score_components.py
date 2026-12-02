"""Remote bridge: optional evaluator score components next to the score (read only, never required)."""
import json
import math
from pathlib import Path
import tempfile
import unittest

from veriloggym._runtime.integrations.remote.bridge import (MAX_SCORE_COMPONENTS_BYTES, SCORE_COMPONENTS_PATH,
                                                score_components, with_score_components)

PARTS = {"function_reward": 1.0, "ppa_reward": 0.9, "score": 1.9}


class ScoreComponentsTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.root = Path(self.temp.name)

    def execution(self, name="synthesis-0001-aaaaaa", *, run="run-1", status="completed", parts=PARTS,
                  operation="synthesis", record="record-1"):
        folder = self.root / "work-1" / "records" / record / "executions" / operation / name
        (folder / "artifacts").mkdir(parents=True)
        (folder / "execution.yaml").write_text(f"operation: {operation}\neda_run_id: {run}\nstatus: {status}\n")
        if parts is not None:
            (folder / SCORE_COMPONENTS_PATH).write_text(json.dumps(parts))
        return folder

    def test_reads_completed_execution_of_the_run(self):
        self.execution()
        self.assertEqual(score_components(self.root, "work-1", "record-1", "run-1"), {"synthesis": PARTS})

    def test_absent_or_unusable_components_are_none(self):
        self.execution("synthesis-0001-nofile", parts=None)
        self.assertIsNone(score_components(self.root, "work-1", "record-1", "run-1"))
        cases = {"other-run": dict(run="run-2"), "running": dict(status="running"),
                 "empty": dict(parts={}), "text": dict(parts={"a": "1"}), "list": dict(parts=[1.0]),
                 "nan": dict(parts={"a": math.nan})}
        for index, (label, change) in enumerate(cases.items()):
            with self.subTest(label):
                self.execution(f"synthesis-{index:04d}-x", record=label, **change)
                self.assertIsNone(score_components(self.root, "work-1", label, "run-1"))

    def test_oversized_or_symbolic_file_is_ignored(self):
        folder = self.execution(record="big", parts={"a": 1.0})
        (folder / SCORE_COMPONENTS_PATH).write_text(" " * (MAX_SCORE_COMPONENTS_BYTES + 1))
        self.assertIsNone(score_components(self.root, "work-1", "big", "run-1"))
        target = self.execution(record="target")
        link = self.execution(record="link", parts=None)
        (link / SCORE_COMPONENTS_PATH).symlink_to(target / SCORE_COMPONENTS_PATH)
        self.assertIsNone(score_components(self.root, "work-1", "link", "run-1"))

    def test_attached_to_candidate_results_and_nested_rows(self):
        self.execution()
        candidate = {"record_id": "record-1", "eda_run_id": "run-1", "score": 1.9, "trajectory": {"work_id": "work-1"}}
        self.assertEqual(with_score_components(dict(candidate), self.root)["score_components"], {"synthesis": PARTS})
        nested = {"work_id": "work-1", "items": [{"rounds": [{"members": [{"record_id": "record-1", "eda_run_id": "run-1"}]}]}]}
        with_score_components(nested, self.root)
        self.assertEqual(nested["items"][0]["rounds"][0]["members"][0]["score_components"], {"synthesis": PARTS})

    def test_never_adds_a_key_without_components_and_never_raises(self):
        plain = {"record_id": "record-1", "eda_run_id": "run-1", "score": 0, "trajectory": {"work_id": "work-1"}}
        self.assertEqual(with_score_components(dict(plain), self.root), plain)  # no Record on disk
        unsafe = {"record_id": "../x", "eda_run_id": "run-1", "trajectory": {"work_id": "work-1"}}
        self.assertNotIn("score_components", with_score_components(dict(unsafe), self.root))


if __name__ == "__main__":
    unittest.main()
