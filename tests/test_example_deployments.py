"""The example deployments load, and each image identity verifies for its Docker image store."""
from pathlib import Path
import unittest

from veriloggym._runtime import environment_runtime as env

ROOT = Path(__file__).resolve().parents[1]
CONTAINERD = ROOT / 'config/examples/environment-deployments.open.yaml'
CLASSIC = ROOT / 'config/examples/environment-deployments.open.classic.yaml'


def containers(path):
    return {tool['id']: tool for tool in env._load_deployment(path)['tool_environments'] if tool['kind'] == 'container'}


class ExampleDeploymentTests(unittest.TestCase):
    def test_both_files_describe_the_same_pinned_environments(self):
        modern, classic = containers(CONTAINERD), containers(CLASSIC)
        self.assertEqual(set(modern), set(classic))
        for identity, tool in modern.items():
            with self.subTest(tool=identity):
                self.assertEqual(tool['sha256'], classic[identity]['sha256'])
                self.assertEqual(tool['image_reference'], classic[identity]['image_reference'])
                self.assertTrue(tool['image_reference'].startswith('ghcr.io/silicon-evol/'))

    def test_containerd_store_reports_the_pinned_manifest_digest(self):
        for identity, tool in containers(CONTAINERD).items():
            with self.subTest(tool=identity):
                self.assertEqual(tool['image_id'], 'sha256:' + tool['sha256'])
                self.assertIsNone(env.verify_container_identity(tool, tool['image_id']))

    def test_classic_store_config_digest_is_bound_by_the_published_manifest(self):
        for identity, tool in containers(CLASSIC).items():
            with self.subTest(tool=identity):
                manifest = env.verify_container_identity(tool, tool['image_id'])
                self.assertIsNotNone(manifest)
                with self.assertRaises(env.EnvironmentPreflightError):
                    env.verify_container_identity(tool, 'sha256:' + '0' * 64)


if __name__ == '__main__':
    unittest.main()
