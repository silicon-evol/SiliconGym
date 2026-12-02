#!/usr/bin/env python3
"""Install an immutable Prepared Environment into the deployment-local store."""

from __future__ import annotations

try:
    from _bootstrap import register_script_module
except ModuleNotFoundError:
    from veriloggym._runtime._bootstrap import register_script_module
register_script_module(__name__, __file__)

import argparse
import os
import shutil
import subprocess
import sys
import tempfile
from pathlib import Path
from typing import Any

from veriloggym._runtime import environment_runtime as environments


REPO_ROOT = Path(__file__).resolve().parents[1]


class ProvisionError(ValueError):
    """Stable administrator-facing provisioning failure."""


def _run(command: list[str], label: str) -> str:
    process = subprocess.run(
        command,
        text=True,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        check=False,
    )
    if process.returncode != 0:
        detail = process.stderr.strip() or process.stdout.strip()
        raise ProvisionError(f"{label} failed: {detail}")
    return process.stdout.strip()


def _tool_by_id(deployment: dict[str, Any], tool_id: str) -> dict[str, Any]:
    matches = [
        entry for entry in deployment["tool_environments"] if entry["id"] == tool_id
    ]
    if len(matches) != 1:
        raise ProvisionError(f"extractor Tool Environment is unavailable: {tool_id}")
    tool = matches[0]
    if tool["kind"] != "container":
        raise ProvisionError("git-7z provisioning requires a container Tool Environment")
    return tool


def _prepared_by_id(deployment: dict[str, Any], prepared_id: str) -> dict[str, Any]:
    matches = [
        entry
        for entry in deployment["prepared_environments"]
        if entry["id"] == prepared_id
    ]
    if len(matches) != 1:
        raise ProvisionError(f"unknown Prepared Environment: {prepared_id}")
    return matches[0]


def _verify_existing(
    destination: Path, manifest: Path, prepared_id: str
) -> bool:
    if not destination.exists():
        return False
    try:
        environments.verify_manifest_tree(destination, manifest)
    except environments.EnvironmentRuntimeError as exc:
        raise ProvisionError(
            f"existing Prepared Environment is invalid; refusing to overwrite: {prepared_id}"
        ) from exc
    return True


def _extract_archive(
    tool: dict[str, Any], archive: Path, output: Path
) -> None:
    runtime_command = tool["runtime_command"]
    if shutil.which(runtime_command) is None:
        raise ProvisionError("container runtime is unavailable for archive extraction")
    actual_image_id = _run(
        [
            runtime_command,
            "image",
            "inspect",
            "--format",
            "{{.Id}}",
            tool["image_reference"],
        ],
        "container image inspection",
    )
    try:
        environments.verify_container_identity(tool, actual_image_id)
    except environments.EnvironmentRuntimeError as exc:
        raise ProvisionError("extractor container image does not match its pinned digest") from exc
    output.mkdir(parents=True, exist_ok=True)
    _run(
        [
            runtime_command,
            "run",
            "--rm",
            "--pull",
            "never",
            "--network",
            "none",
            "--user",
            f"{os.getuid()}:{os.getgid()}",
            "--mount",
            f"type=bind,src={archive.parent},dst=/vg/input,readonly",
            "--mount",
            f"type=bind,src={output},dst=/vg/output",
            actual_image_id,
            "7z",
            "x",
            "-y",
            "-o/vg/output",
            f"/vg/input/{archive.name}",
        ],
        f"archive extraction for {archive.name}",
    )


def provision(prepared_id: str, deployment_path: Path) -> dict[str, str]:
    deployment = environments._load_deployment(deployment_path)
    prepared = _prepared_by_id(deployment, prepared_id)
    manifest_path = environments._deployment_path(
        prepared["manifest_path"], "Prepared Environment manifest_path"
    )
    if environments.runtime.sha256_file(manifest_path) != prepared["sha256"]:
        raise ProvisionError("Prepared Environment manifest hash is invalid")
    destination = environments._deployment_path(
        prepared["directory_path"], "Prepared Environment directory_path"
    )
    if _verify_existing(destination, manifest_path, prepared_id):
        return {
            "prepared_environment_id": prepared_id,
            "sha256": prepared["sha256"],
            "status": "already-present",
        }

    provision_spec = prepared["provision"]
    if provision_spec is None or provision_spec["kind"] != "git-7z":
        raise ProvisionError(
            f"Prepared Environment has no supported provisioner: {prepared_id}"
        )
    tool = _tool_by_id(
        deployment, provision_spec["extractor_tool_environment_id"]
    )
    manifest_entries = environments._read_tree_manifest(manifest_path)
    if any(identity["file_type"] != "file" for identity in manifest_entries.values()):
        raise ProvisionError("git-7z provisioner supports regular-file manifests only")

    destination.parent.mkdir(parents=True, exist_ok=True)
    temporary_destination = destination.parent / f".{prepared_id}.{os.urandom(4).hex()}.tmp"
    if temporary_destination.exists():
        raise ProvisionError("Prepared Environment temporary directory collision")
    with tempfile.TemporaryDirectory(prefix="veriloggym-environment-source.") as source_tmp:
        source_root = Path(source_tmp) / "repository"
        try:
            _run(
                [
                    "git",
                    "clone",
                    "--depth=1",
                    "--filter=blob:none",
                    "--no-checkout",
                    provision_spec["repository_url"],
                    str(source_root),
                ],
                "Prepared Environment source clone",
            )
            actual_commit = _run(
                ["git", "-C", str(source_root), "rev-parse", "HEAD"],
                "Prepared Environment source identity check",
            )
            if actual_commit != provision_spec["source_commit"]:
                raise ProvisionError(
                    "Prepared Environment source HEAD does not match the pinned commit"
                )
            archive_paths: list[Path] = []
            for relative in sorted(manifest_entries):
                relative_path = Path(relative)
                if relative_path.parent.as_posix() != provision_spec["source_prefix"]:
                    raise ProvisionError(
                        "Prepared Environment manifest path is outside provision source_prefix"
                    )
                archive_paths.append(
                    source_root
                    / provision_spec["source_prefix"]
                    / f"{relative_path.name}{provision_spec['archive_suffix']}"
                )
            _run(
                [
                    "git",
                    "-C",
                    str(source_root),
                    "checkout",
                    provision_spec["source_commit"],
                    "--",
                    *[
                        str(path.relative_to(source_root))
                        for path in archive_paths
                    ],
                ],
                "Prepared Environment archive checkout",
            )
            output_directory = temporary_destination / provision_spec["source_prefix"]
            for archive in archive_paths:
                if not archive.is_file() or archive.is_symlink():
                    raise ProvisionError(
                        f"Prepared Environment archive is missing: {archive.name}"
                    )
                _extract_archive(tool, archive, output_directory)
            for path in temporary_destination.rglob("*"):
                if path.is_symlink():
                    raise ProvisionError(
                        "Prepared Environment extraction produced a symbolic link"
                    )
                if path.is_file():
                    os.chmod(path, 0o444)
            for path in sorted(
                (candidate for candidate in temporary_destination.rglob("*") if candidate.is_dir()),
                reverse=True,
            ):
                os.chmod(path, 0o555)
            environments.verify_manifest_tree(temporary_destination, manifest_path)
            os.chmod(temporary_destination, 0o555)
            os.replace(temporary_destination, destination)
            environments.runtime._fsync_directory(destination.parent)
        finally:
            if temporary_destination.exists():
                for path in sorted(temporary_destination.rglob("*"), reverse=True):
                    try:
                        if not path.is_symlink():
                            os.chmod(path, 0o700)
                    except FileNotFoundError:
                        pass
                os.chmod(temporary_destination, 0o700)
                shutil.rmtree(temporary_destination)
    return {
        "prepared_environment_id": prepared_id,
        "sha256": prepared["sha256"],
        "status": "installed",
    }


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("prepared_environment_id")
    parser.add_argument(
        "--deployment", type=Path, default=environments.DEFAULT_DEPLOYMENT
    )
    arguments = parser.parse_args()
    try:
        result = provision(
            arguments.prepared_environment_id, arguments.deployment.resolve()
        )
    except (
        ProvisionError,
        environments.EnvironmentRuntimeError,
        environments.runtime.RuntimeProtocolError,
        OSError,
    ) as exc:
        print(f"environment provisioning error: {exc}", file=sys.stderr)
        return 2
    for key, value in result.items():
        print(f"{key}\t{value}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
