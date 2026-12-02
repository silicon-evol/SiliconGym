#!/usr/bin/env python3
"""Resolve VerilogGym logical paths independently of repository layout.

Published benchmark references intentionally stay relative (for example,
``designs/opentitan/...``).  Data namespaces live below ``data/`` while core
runtime namespaces live at the repository root.  Keeping that mapping here
means a future relocation of the data store does not require rewriting every
Instance, Configuration, Dataset, or Qualification document.
"""

from __future__ import annotations

try:
    from _bootstrap import register_script_module
except ModuleNotFoundError:
    from veriloggym._runtime._bootstrap import register_script_module
register_script_module(__name__, __file__)

from contextlib import contextmanager
import os
from pathlib import Path, PurePosixPath
import stat
import threading


REPO_ROOT = Path(__file__).resolve().parents[1]
DATA_NAMESPACES = frozenset({"designs", "registry", "datasets", "shared"})


class ProjectPathError(ValueError):
    """Raised when a logical project path is unsafe or outside known roots."""


_SCOPE = threading.local()


@contextmanager
def resolution_scope():
    """Memoize symlink resolution of directories during ONE synchronous check.

    Equivalent to Path.resolve() while the tree is unchanged during the check
    (the same assumption the unscoped per-call resolution already makes); it is
    never shared across checks, threads or processes, and file bytes/types are
    still read and verified by the callers on every check.
    """
    if getattr(_SCOPE, 'directories', None) is not None:
        yield
        return
    _SCOPE.directories = {}
    try:
        yield
    finally:
        _SCOPE.directories = None


def _resolve(path: Path) -> Path:
    directories = getattr(_SCOPE, 'directories', None)
    text = str(path)
    if directories is None or not path.is_absolute() or os.path.normpath(text) != text or text == '/':
        return path.resolve()
    return Path(_resolved_text(text, directories))


def _resolved_text(text, directories):
    """os.path.realpath(text) for a normalized absolute path, parents memoized."""
    value = directories.get(text)
    if value is not None:
        return value
    parent, name = os.path.split(text)
    base = parent if parent == '/' else _resolved_text(parent, directories)
    joined = os.path.join(base, name)
    try:
        symbolic = stat.S_ISLNK(os.lstat(joined).st_mode)
    except OSError:
        symbolic = False  # Non-strict realpath keeps a missing component as-is.
    value = os.path.realpath(joined) if symbolic else joined
    directories[text] = value
    return value


def data_root(repo_root: Path = REPO_ROOT) -> Path:
    """Return the physical data root; all published data references use this map."""

    return _resolve(_resolve(repo_root) / "data")


def _safe_logical(value: str) -> PurePosixPath:
    if not value or "\\" in value or "\x00" in value:
        raise ProjectPathError(f"invalid logical path: {value!r}")
    logical = PurePosixPath(value)
    if not logical.parts or logical.is_absolute() or logical.as_posix() != value:
        raise ProjectPathError(f"logical path must be canonical and relative: {value!r}")
    if any(part in {"", ".", ".."} for part in logical.parts):
        raise ProjectPathError(f"logical path contains an unsafe segment: {value!r}")
    return logical


def resolve_logical_path(
    value: str,
    *,
    repo_root: Path = REPO_ROOT,
    selected_data_root: Path | None = None,
) -> Path:
    """Resolve one canonical logical path under its physical namespace root."""

    logical = _safe_logical(value)
    repository = _resolve(repo_root)
    base = (_resolve(selected_data_root or repository / "data")
            if logical.parts[0] in DATA_NAMESPACES else repository)
    return base.joinpath(*logical.parts)


def resolve_user_path(
    value: str | Path,
    *,
    repo_root: Path = REPO_ROOT,
    selected_data_root: Path | None = None,
) -> Path:
    """Resolve CLI input while preserving explicit absolute paths."""

    candidate = Path(value)
    if candidate.is_absolute():
        return candidate.resolve()
    return resolve_logical_path(
        candidate.as_posix(),
        repo_root=repo_root,
        selected_data_root=selected_data_root,
    ).resolve()


def logical_path(
    path: Path,
    *,
    repo_root: Path = REPO_ROOT,
    selected_data_root: Path | None = None,
) -> str:
    """Serialize a physical project path without embedding a machine path."""

    physical = str(_resolve(path))
    repository = _resolve(repo_root)
    data = str(_resolve(selected_data_root or repository / "data"))
    # Resolved paths are absolute and normalized: a '/'-bounded prefix test is
    # the same component-wise relation as PurePath.relative_to, without its cost.
    value = _relative_text(physical, data)
    if value is None:
        value = _relative_text(physical, str(repository))
    if value is None:
        raise ProjectPathError(
            f"path is outside the SiliconGym repository and data roots: {path}"
        )
    _safe_logical(value)
    return value


def _relative_text(physical: str, base: str) -> str | None:
    if physical == base:
        return "."
    prefix = base if base.endswith("/") else base + "/"
    return physical[len(prefix):] if physical.startswith(prefix) else None
