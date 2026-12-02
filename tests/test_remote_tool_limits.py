"""Remote bridge tool_limits: per-service slots by default, one shared slot set with an explicit directory."""
from contextlib import ExitStack
import json
from pathlib import Path
import tempfile
import threading
import time
import unittest

from veriloggym._runtime.durable_process import ProcessError, _admission_slots
from veriloggym._runtime.integrations.remote.bridge import Bridge


def lease(root, name):
    return dict(kind='host-phase', directory=str(root / name), phase='test')


class ToolLimitsTests(unittest.TestCase):
    def setUp(self):
        temporary = tempfile.TemporaryDirectory(prefix='vg-tool-limits-')
        self.addCleanup(temporary.cleanup)
        self.root = Path(temporary.name).resolve()
        self.shared = self.root / 'shared-tool-slots'

    def bridge(self, name, tool_limits):
        folder = self.root / name
        folder.mkdir()
        profile = folder / 'profile.json'
        profile.write_text(json.dumps(dict(schema_version=1, socket='bridge.sock', workspaces_root='workspaces',
                                           jobs=2, datasets={}, tool_limits=tool_limits)))
        bridge = Bridge(profile)
        self.addCleanup(bridge.close)
        return bridge

    def test_default_slots_are_private_to_each_service(self):
        a, b = self.bridge('a', dict(slots=1)), self.bridge('b', dict(slots=1))
        self.assertEqual(a.tool_admission['directory'], str(a.control / 'tool-slots'))
        self.assertNotEqual(a.tool_admission['directory'], b.tool_admission['directory'])

    def test_explicit_directory_is_one_slot_set_across_services(self):
        a = self.bridge('a', dict(slots=1, directory=str(self.shared)))
        b = self.bridge('b', dict(slots=1, directory=str(self.shared)))
        self.assertEqual(a.tool_admission, b.tool_admission)
        order, first_admitted, release = [], threading.Event(), threading.Event()

        def hold(policy, name, wait_for=None):
            with _admission_slots(policy, lease(self.root, name), dict(memory_bytes=0, pids=0),
                                  lambda: False, 30, lambda: True) as details:
                order.append((name, round(details['wait_seconds'], 2)))
                first_admitted.set()
                if wait_for is not None:
                    wait_for.wait(10)

        first = threading.Thread(target=hold, args=(a.tool_admission, 'a', release))
        first.start()
        first_admitted.wait(10)
        second = threading.Thread(target=hold, args=(b.tool_admission, 'b'))
        second.start()
        time.sleep(0.5)
        self.assertEqual([name for name, _ in order], ['a'])  # b waits for a's slot
        release.set()
        first.join(10); second.join(10)
        self.assertEqual([name for name, _ in order], ['a', 'b'])
        self.assertGreaterEqual(order[1][1], 0.4)

    def test_relative_or_mismatched_shared_limits_are_refused(self):
        with self.assertRaises(ValueError):
            self.bridge('rel', dict(slots=1, directory='relative/slots'))
        a = self.bridge('a', dict(slots=1, directory=str(self.shared)))
        b = self.bridge('b', dict(slots=2, directory=str(self.shared)))
        with _admission_slots(a.tool_admission, lease(self.root, 'a'), dict(memory_bytes=0, pids=0),
                              lambda: False, 5, lambda: True):
            pass
        with self.assertRaises(ProcessError):
            with ExitStack() as stack:
                stack.enter_context(_admission_slots(b.tool_admission, lease(self.root, 'b'),
                                                     dict(memory_bytes=0, pids=0), lambda: False, 5, lambda: True))


if __name__ == '__main__':
    unittest.main()
