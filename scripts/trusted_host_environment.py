"""Minimal environment for trusted Gym host subprocesses, never Agent mounts.

An explicitly selected Python/venv must also serve host scripts whose shebang
uses ``env python3``. Preserve the lexical executable parent (not its resolved
symlink target), otherwise a virtualenv would silently become the base Python.
EDA container environments and model sandboxes are independent of this helper.
"""

try:
    from _bootstrap import register_script_module
except ModuleNotFoundError:
    from veriloggym._runtime._bootstrap import register_script_module
register_script_module(__name__, __file__)
import os
from pathlib import Path
import sys


def minimal_environment():
    python_bin = str(Path(sys.executable).absolute().parent)
    inherited_path = os.environ.get('PATH', '/usr/bin:/bin')
    result = {'PATH': python_bin + os.pathsep + inherited_path,
              'PYTHONDONTWRITEBYTECODE': '1'}
    for name in ('LANG', 'LC_ALL', 'TZ'):
        value = os.environ.get(name)
        if value:
            result[name] = value
    return result
