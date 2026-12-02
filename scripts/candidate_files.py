"""Candidate filesystem encoding, fingerprinting and read-only freezing.

All entries (including invalid ones) are represented without following links
or opening special files. This layer does not decide Task legality, seal a
Record, allocate IDs, or dispatch EDA. TSV encoding remains byte-compatible.
"""
from __future__ import annotations

try:
    from _bootstrap import register_script_module
except ModuleNotFoundError:
    from veriloggym._runtime._bootstrap import register_script_module
register_script_module(__name__, __file__)

import base64
import csv
from contextlib import closing
from itertools import chain
import os
from pathlib import Path
import re
import stat
import sqlite3
import tempfile
from typing import Sequence

from veriloggym._runtime.file_io import sha256_bytes, sha256_file, iter_tree_paths
from veriloggym.contracts import RuntimeProtocolError, require_relative_path

CANDIDATE_FILES_HEADER = ("relative_path", "sha256", "size_bytes")
CANDIDATE_TREE_HEADER = (
    "relative_path_base64",
    "entry_type",
    "content_sha256",
    "size_bytes",
)
TREE_MEMORY_ENTRIES = 4096

def _parse_candidate_manifest(path: Path) -> dict[str, tuple[str, int]]:
    return dict(_candidate_manifest_rows(path))


def _candidate_manifest_rows(path: Path):
    if not path.is_file() or path.is_symlink():
        raise RuntimeProtocolError(f"candidate manifest is missing or symbolic: {path}")
    with path.open(encoding="utf-8", newline="") as stream:
        reader = csv.reader(stream, delimiter="\t", quoting=csv.QUOTE_NONE)
        try:
            header = tuple(next(reader))
        except StopIteration as exc:
            raise RuntimeProtocolError("candidate manifest is empty") from exc
        if header != CANDIDATE_FILES_HEADER:
            raise RuntimeProtocolError("candidate manifest header is invalid")
        previous = ""
        for line_number, row in enumerate(reader, start=2):
            if len(row) != 3:
                raise RuntimeProtocolError(
                    f"candidate manifest row {line_number} has the wrong field count"
                )
            relative_path, digest, raw_size = row
            require_relative_path("candidate manifest path", relative_path)
            if relative_path <= previous:
                raise RuntimeProtocolError(
                    "candidate manifest paths are not strictly byte-sorted and unique"
                )
            if re.fullmatch(r"[0-9a-f]{64}", digest) is None:
                raise RuntimeProtocolError("candidate manifest contains an invalid SHA-256")
            try:
                size = int(raw_size)
            except ValueError as exc:
                raise RuntimeProtocolError("candidate manifest contains an invalid size") from exc
            if size < 0:
                raise RuntimeProtocolError("candidate manifest contains a negative size")
            yield relative_path, (digest, size)
            previous = relative_path



def _manifest_bytes(runfiles_dir: Path, relative_paths: Sequence[str]) -> bytes:
    lines = ["\t".join(CANDIDATE_FILES_HEADER) + "\n"]
    for relative_path in sorted(relative_paths, key=lambda item: item.encode("utf-8")):
        require_relative_path("candidate path", relative_path)
        candidate = runfiles_dir / relative_path
        if candidate.is_symlink() or not candidate.is_file():
            raise RuntimeProtocolError(
                f"candidate file is missing, non-regular, or symbolic: {relative_path}"
            )
        lines.append(
            f"{relative_path}\t{sha256_file(candidate)}\t{candidate.stat().st_size}\n"
        )
    return "".join(lines).encode("utf-8")



def _candidate_tree_paths(runfiles_dir: Path):
    """Byte-sorted complete traversal, spilling large inventories to disk.

    Small candidates keep the existing in-memory fast path. Neither scandir
    nor the spill path materializes a large directory/tree in Python memory.
    The ordering and encoded manifests remain unchanged.
    """

    if not runfiles_dir.exists():
        return
    if runfiles_dir.is_symlink() or not runfiles_dir.is_dir():
        raise RuntimeProtocolError("Record runfiles root is not a real directory")
    with closing(iter_tree_paths(runfiles_dir)) as iterator:
        entries = []
        for path in iterator:
            relative = os.fsencode(os.path.relpath(path, runfiles_dir))
            entries.append(relative)
            if len(entries) > TREE_MEMORY_ENTRIES:
                with tempfile.TemporaryDirectory(prefix='vg-candidate-index-') as temporary:
                    with closing(sqlite3.connect(str(Path(temporary) / 'paths.db'))) as db:
                        db.execute('PRAGMA journal_mode=OFF')
                        db.execute('PRAGMA cache_size=-1024')
                        db.execute('PRAGMA temp_store=FILE')
                        db.execute('CREATE TABLE paths (path BLOB PRIMARY KEY) WITHOUT ROWID')
                        db.executemany('INSERT INTO paths VALUES (?)',
                                       ((value,) for value in chain(entries,
                                        (os.fsencode(os.path.relpath(p, runfiles_dir)) for p in iterator))))
                        for (value,) in db.execute('SELECT path FROM paths ORDER BY path'):
                            yield runfiles_dir / os.fsdecode(value)
                return
        for relative in sorted(entries):
            yield runfiles_dir / os.fsdecode(relative)



def _candidate_entry_type(mode: int) -> str:
    if stat.S_ISREG(mode):
        return "regular"
    if stat.S_ISDIR(mode):
        return "directory"
    if stat.S_ISLNK(mode):
        return "symlink"
    if stat.S_ISFIFO(mode):
        return "fifo"
    if stat.S_ISSOCK(mode):
        return "socket"
    if stat.S_ISBLK(mode):
        return "block-device"
    if stat.S_ISCHR(mode):
        return "character-device"
    return "other"



def _candidate_state_manifest_bytes(runfiles_dir: Path) -> bytes:
    return b''.join(_candidate_state_manifest_chunks(runfiles_dir))


def _candidate_state_manifest_chunks(runfiles_dir: Path):
    """Fingerprint the complete tree, including invalid and non-regular entries.

    Paths are base64 encoded so even an invalid name containing tabs, newlines, or
    undecodable bytes can be sealed without corrupting the TSV representation.
    Symbolic links are hashed by link text and are never dereferenced.  Special
    files are represented by type only and are never opened.
    """

    yield ("\t".join(CANDIDATE_TREE_HEADER) + "\n").encode()
    for path in _candidate_tree_paths(runfiles_dir):
        relative_bytes = os.fsencode(os.path.relpath(path, runfiles_dir))
        encoded_path = base64.b64encode(relative_bytes).decode("ascii")
        metadata = path.lstat()
        entry_type = _candidate_entry_type(metadata.st_mode)
        if entry_type == "regular":
            digest = sha256_file(path)
            size = metadata.st_size
        elif entry_type == "symlink":
            target = os.fsencode(os.readlink(path))
            digest = sha256_bytes(target)
            size = len(target)
        else:
            digest = "-"
            size = 0
        yield f"{encoded_path}\t{entry_type}\t{digest}\t{size}\n".encode()


def _candidate_file_manifest_chunks(runfiles_dir: Path):
    yield ("\t".join(CANDIDATE_FILES_HEADER) + "\n").encode()
    for path in _candidate_tree_paths(runfiles_dir):
        metadata = path.lstat()
        if not stat.S_ISREG(metadata.st_mode):
            continue
        relative = os.path.relpath(path, runfiles_dir).replace(os.sep, '/')
        try:
            require_relative_path('candidate path', relative)
        except RuntimeProtocolError:
            continue
        yield f'{relative}\t{sha256_file(path)}\t{metadata.st_size}\n'.encode()



def _safe_regular_candidate_paths(runfiles_dir: Path) -> tuple[list[str], list[str]]:
    paths: list[str] = []
    unsafe: list[str] = []
    for path in _candidate_tree_paths(runfiles_dir):
        metadata = path.lstat()
        if not stat.S_ISREG(metadata.st_mode):
            continue
        relative = os.path.relpath(path, runfiles_dir).replace(os.sep, "/")
        try:
            require_relative_path("candidate path", relative)
        except RuntimeProtocolError:
            unsafe.append(base64.b64encode(os.fsencode(relative)).decode("ascii"))
            continue
        paths.append(relative)
    return sorted(paths, key=lambda item: item.encode("utf-8")), unsafe



def _freeze_runfiles(runfiles_dir: Path) -> None:
    for path in iter_tree_paths(runfiles_dir):
        metadata = path.lstat()
        if stat.S_ISLNK(metadata.st_mode):
            # chmod would affect the target.  Read-only parent directories make
            # the link entry itself non-replaceable in the supported sandbox.
            continue
        if stat.S_ISDIR(metadata.st_mode):
            path.chmod(0o555)
        else:
            path.chmod(0o444)
    runfiles_dir.chmod(0o555)
