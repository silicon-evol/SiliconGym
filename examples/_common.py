"""Shared setup for the examples: repository paths, Dataset and Gym construction, demo helpers."""
from __future__ import annotations

import argparse
from datetime import datetime, timezone
import json
from pathlib import Path
import re
import subprocess
import sys

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))  # lets the examples run from a checkout even without `pip install -e .`

DEFAULT_DATASET = 'data/datasets/codev-r1-starter/dataset.yaml'
# A starter problem whose demo bug is caught by the checker; pass --sample to draw one instead.
DEFAULT_INSTANCE = 'codev-72739--subdesigns--top--tasks--rtl--instances--default'
LOCAL_DEPLOYMENT = ROOT / 'config/environment-deployments.yaml'
EXAMPLES = ROOT / 'config/examples'


def parser(description: str, *, one_problem: bool = False) -> argparse.ArgumentParser:
    result = argparse.ArgumentParser(description=description)
    result.add_argument('--dataset', default=DEFAULT_DATASET,
                        help='resolved Dataset YAML; relative paths are resolved against the repository root '
                             '(default: the CodeV-R1 starter Dataset)')
    result.add_argument('--split', default='train')
    result.add_argument('--seed', type=int, default=0, help='sampling seed')
    if one_problem:
        result.add_argument('--instance', default=DEFAULT_INSTANCE,
                            help='Instance ID to use (default: a fixed starter problem)')
        result.add_argument('--sample', action='store_true',
                            help='sample a random problem from --split (with --seed) instead of --instance')
    result.add_argument('--deployment', type=Path, default=None,
                        help='deployment YAML (default: config/environment-deployments.yaml if present, '
                             'otherwise the example for your Docker image store in config/examples/)')
    return result


def load_dataset(path: str):
    from veriloggym import VerilogGymDataset
    location = Path(path) if Path(path).is_absolute() else ROOT / path
    if not location.is_file():
        raise SystemExit(f'Dataset not found: {location}\n'
                         'Restore the data pack first; see docs/quickstart.md.')
    return VerilogGymDataset(location)


def one_item_batch(dataset, args):
    """A one-problem batch: either the chosen Instance or a seeded sample."""
    if args.sample:
        return dataset.sample(split=args.split, batch_size=1, seed=args.seed)
    return dataset.select(split=args.split, instance_ids=[args.instance])


def docker_image_store() -> str:
    """'containerd' or 'classic': which Docker image store reports image IDs here."""
    try:
        status = subprocess.run(['docker', 'info', '-f', '{{json .DriverStatus}}'],
                                capture_output=True, text=True, timeout=30).stdout
    except (OSError, subprocess.TimeoutExpired):
        return 'containerd'
    return 'containerd' if 'io.containerd.snapshotter' in status else 'classic'


def deployment_path(explicit: Path | None = None) -> Path:
    """An explicit file wins, then config/environment-deployments.yaml, then the matching example."""
    if explicit is not None:
        return explicit.resolve()
    if LOCAL_DEPLOYMENT.is_file():
        return LOCAL_DEPLOYMENT
    suffix = '' if docker_image_store() == 'containerd' else '.classic'
    return EXAMPLES / f'environment-deployments.open{suffix}.yaml'


def make_gym(name: str, deployment: Path | None = None):
    from veriloggym import Gym
    stamp = datetime.now(timezone.utc).strftime('%Y%m%dT%H%M%SZ')
    workspaces = ROOT / 'workspaces' / 'examples' / f'{name}-{stamp}'
    return Gym(workspaces_root=workspaces, deployment_path=deployment_path(deployment)), workspaces


def now() -> str:
    return datetime.now(timezone.utc).isoformat(timespec='seconds').replace('+00:00', 'Z')


def show(title: str, value) -> None:
    print(f'\n== {title}')
    print(value if isinstance(value, str) else json.dumps(value, indent=2, ensure_ascii=False))


# --- CodeV-R1 demo helpers (examples 01 and 02) ---------------------------------------------

def demo_reference_code(instance_id: str) -> str:
    """The problem's reference design, read from its hidden oracle.

    For the demo only, so it can run without a model. A model never sees these
    files, and training code must not read them either.
    """
    from veriloggym._runtime import project_paths
    from veriloggym._runtime import protocol_runtime as runtime
    instance = ROOT / 'data/designs' / instance_id.replace('--', '/')
    definition = runtime.load_document(instance / 'instance.yaml', 'instance')
    oracle = project_paths.resolve_logical_path(definition['hidden_oracle'][0]['path'], repo_root=ROOT)
    return json.loads(oracle.read_text())['references'][0]['code']


def break_design(code: str) -> str:
    """A small, deliberate functional bug: invert the first assigned value.

    The checker compares behaviour with the reference, so on some problems this
    mutation is functionally invisible and the "broken" answer still passes.
    """
    patterns = ((r'(\bassign\s+[^=;]+=\s*)(?!\s*#)([^;]+);', r'\1~(\2);'),
                (r'(<=\s*)(?!\s*#)([^;]+);', r'\1~(\2);'),
                (r'(?<![<>=!])==(?!=)', '!='))
    for pattern, replacement in patterns:
        broken, count = re.subn(pattern, replacement, code, count=1)
        if count:
            return broken
    return 'module broken(); endmodule\n'


def codev_response(code: str) -> str:
    """CodeV-R1 answers are free text; the checker reads the last ```verilog block inside <answer>."""
    return '<think>demo</think><answer>\n```verilog\n' + code + '\n```\n</answer>'
