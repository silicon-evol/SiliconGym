#!/usr/bin/env python3
"""Print one scalar field from a trusted YAML protocol document."""

from __future__ import annotations

try:
    from _bootstrap import register_script_module
except ModuleNotFoundError:
    from veriloggym._runtime._bootstrap import register_script_module
register_script_module(__name__, __file__)

import argparse
from pathlib import Path
from typing import Any

import yaml


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("document", type=Path)
    parser.add_argument("field", help="dot-separated mapping key")
    arguments = parser.parse_args()
    value: Any = yaml.safe_load(arguments.document.read_text(encoding="utf-8"))
    for key in arguments.field.split("."):
        if not isinstance(value, dict) or key not in value:
            raise SystemExit(f"field does not exist: {arguments.field}")
        value = value[key]
    if value is None:
        return 0
    if isinstance(value, bool):
        print("true" if value else "false")
    elif isinstance(value, (str, int, float)) and not isinstance(value, complex):
        print(value)
    else:
        raise SystemExit(f"field is not scalar: {arguments.field}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
