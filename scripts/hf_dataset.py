#!/usr/bin/env python3
"""Export/validate a local HF public Dataset view. Never upload, train, or run EDA."""

from __future__ import annotations

try:
    from _bootstrap import register_script_module
except ModuleNotFoundError:
    from veriloggym._runtime._bootstrap import register_script_module
register_script_module(__name__, __file__)

import argparse
import json
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]

from veriloggym import GymError, VerilogGymDataset


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    commands = parser.add_subparsers(dest="command", required=True)
    export = commands.add_parser("export", help="write a new local DatasetDict/Parquet bundle")
    export.add_argument("dataset", type=Path, help="existing resolved Dataset YAML")
    export.add_argument("--output", type=Path, required=True, help="new output directory; never overwrites")
    validate = commands.add_parser("validate", help="check local files, live definitions and Qualification")
    validate.add_argument("directory", type=Path)
    validate.add_argument("--expected-manifest-sha256")
    args = parser.parse_args()
    try:
        if args.command == "export":
            print(VerilogGymDataset(args.dataset).export_hf(args.output))
        else:
            dataset = VerilogGymDataset.from_hf(args.directory, expected_manifest_sha256=args.expected_manifest_sha256)
            print(json.dumps({"status": "validated", "dataset_id": dataset.dataset_id,
                              "dataset_sha256": dataset.sha256, "split_counts": dataset.document["split_counts"]}))
    except GymError as exc:
        parser.exit(2, f"HF Dataset error: {exc}\n")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
