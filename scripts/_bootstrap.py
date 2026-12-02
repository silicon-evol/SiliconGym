"""One module identity for library imports, direct-file commands and task runners.

Library code imports the runtime as ``veriloggym._runtime.<module>`` and never
changes ``sys.path``. A standalone command (``python3 scripts/<command>.py``)
imports this file by its bare name first; it then makes the repository root
importable (appended, so it never shadows the caller's modules) and registers
the running file under its package name. Task runners that put ``scripts/`` on
``sys.path`` themselves and use bare module names share the same objects.
"""
from importlib import import_module
from pathlib import Path
import sys

_SCRIPTS_DIR = Path(__file__).resolve().parent
PACKAGE = "veriloggym._runtime"

if __name__ == "_bootstrap" and str(_SCRIPTS_DIR.parent) not in sys.path:
    sys.path.append(str(_SCRIPTS_DIR.parent))


def _bare_names_enabled() -> bool:
    """Bare aliases only where the caller opted into them by putting scripts/ on sys.path."""
    return any(Path(entry or ".").resolve() == _SCRIPTS_DIR for entry in sys.path)


def register_script_module(name: str, filename: str) -> None:
    """Share package/bare identities before importing module dependencies."""
    short = Path(filename).stem
    qualified = PACKAGE + "." + ".".join(Path(filename).resolve().relative_to(_SCRIPTS_DIR).with_suffix("").parts)
    if name not in {short, qualified, "__main__"} or name not in sys.modules:
        return
    if name == qualified and not _bare_names_enabled():
        return
    module = sys.modules[name]
    canonical = sys.modules.get(qualified)
    if name == short and canonical is not None and canonical is not module:
        # Already imported by its package name before scripts/ was put on sys.path:
        # hand bare-name importers that module object instead of a second copy.
        sys.modules[short] = canonical
        return
    for alias in (qualified, short):
        previous = sys.modules.setdefault(alias, module)
        if previous is not module:
            raise ImportError(f"conflicting module identity for {qualified}: {alias}")
    setattr(import_module(qualified.rpartition(".")[0]), short, module)


register_script_module(__name__, __file__)
