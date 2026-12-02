"""SiliconGym runtime: the modules in the repository's ``scripts/`` directory.

They are imported as ``veriloggym._runtime.<module>``; the command-line entry
points stay at ``scripts/<command>``. The runtime, task data and schemas are
read from the source checkout, so SiliconGym must be installed in editable mode
(``pip install -e .``) from a clone of the repository.
"""
from pathlib import Path

_SCRIPTS = Path(__file__).resolve().parents[2] / "scripts"
if not (_SCRIPTS / "_bootstrap.py").is_file():
    raise ImportError(
        "SiliconGym runs from a source checkout: clone the repository and install it with "
        "`python3 -m pip install -e .` (see docs/quickstart.md). A non-editable install "
        "does not contain the runtime, schemas or task data.")
__path__ = [str(_SCRIPTS)]
