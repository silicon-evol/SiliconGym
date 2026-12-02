"""Byte/document IO shared by readers, publishers and lightweight EDA adapters.

No Registry, schema, lifecycle, EDA or reward knowledge belongs here. Callers
choose their permissions and directory durability; their document validation
and overwrite policy remain at the owning layer.
"""
from __future__ import annotations

try:
    from _bootstrap import register_script_module
except ModuleNotFoundError:
    from veriloggym._runtime._bootstrap import register_script_module
register_script_module(__name__, __file__)

import hashlib
import fcntl
from contextlib import closing, contextmanager
import json
from functools import lru_cache
import os
from pathlib import Path


@contextmanager
def file_lock(path: Path, *, blocking: bool = True):
    from veriloggym.contracts import RuntimeProtocolError
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("a+") as stream:
        flags = fcntl.LOCK_EX
        if not blocking:
            flags |= fcntl.LOCK_NB
        try:
            fcntl.flock(stream.fileno(), flags)
        except BlockingIOError as exc:
            raise RuntimeProtocolError(f"lock is already held: {path}") from exc
        try:
            yield
        finally:
            fcntl.flock(stream.fileno(), fcntl.LOCK_UN)


def iter_tree_entries(root: Path, *, missing_ok=False):
    """Lazy traversal without following symlinks or listing whole directories."""
    if root.is_symlink() or not root.is_dir():
        raise ValueError('tree root must be a non-symbolic directory')
    stack = [os.scandir(root)]
    try:
        while stack:
            entry = next(stack[-1], None)
            if entry is None:
                stack.pop().close()
                continue
            yield entry
            if entry.is_dir(follow_symlinks=False):
                try:
                    stack.append(os.scandir(entry.path))
                except FileNotFoundError:
                    if not missing_ok:
                        raise
    finally:
        for iterator in stack:
            iterator.close()


def iter_tree_paths(root: Path, *, missing_ok=False):
    """Keep the Path interface while sharing the no-follow scandir traversal."""
    with closing(iter_tree_entries(root, missing_ok=missing_ok)) as entries:
        for entry in entries:
            yield Path(entry.path)


@lru_cache(maxsize=1)
def safe_yaml_loader():
    """Strict YAML parsing, without importing the schema/runtime layers."""
    import yaml
    from veriloggym.contracts import ProtocolValidationError

    class ProtocolSafeLoader(getattr(yaml, 'CSafeLoader', yaml.SafeLoader)):
        pass

    ProtocolSafeLoader.yaml_implicit_resolvers = {
        key: [resolver for resolver in resolvers if resolver[0] != 'tag:yaml.org,2002:timestamp']
        for key, resolvers in yaml.SafeLoader.yaml_implicit_resolvers.items()}

    def construct_mapping(loader, node, deep=False):
        mapping = {}
        for key_node, value_node in node.value:
            key = loader.construct_object(key_node, deep=deep)
            if not isinstance(key, str):
                raise ProtocolValidationError(f'non-string YAML mapping key at line {key_node.start_mark.line + 1}')
            if key in mapping:
                raise ProtocolValidationError(f'duplicate YAML mapping key at line {key_node.start_mark.line + 1}: {key}')
            mapping[key] = loader.construct_object(value_node, deep=deep)
        return mapping

    ProtocolSafeLoader.add_constructor(yaml.resolver.BaseResolver.DEFAULT_MAPPING_TAG, construct_mapping)
    return ProtocolSafeLoader


def unique_json_object(pairs):
    from veriloggym.contracts import ProtocolValidationError
    mapping = {}
    for key, value in pairs:
        if key in mapping:
            raise ProtocolValidationError(f'duplicate JSON object key: {key}')
        mapping[key] = value
    return mapping


def parse_document(text, json_format=False):
    if json_format:
        return json.loads(text, object_pairs_hook=unique_json_object)
    import yaml
    return yaml.load(text, Loader=safe_yaml_loader())


def read_document_bytes(path, *, expected_sha256=None, max_bytes=8 * 1024 * 1024):
    """Read/hash current bytes once; file size is never an integrity shortcut."""
    from veriloggym.contracts import ProtocolValidationError
    if not path.is_file():
        raise ProtocolValidationError(f'document does not exist: {path}')
    limit_label = '8 MiB' if max_bytes == 8 * 1024 * 1024 else f'{max_bytes} bytes'
    size = path.stat().st_size if max_bytes is not None else None
    if max_bytes is not None and size > max_bytes:
        raise ProtocolValidationError(f'protocol document exceeds {limit_label}: {path}')
    with path.open('rb') as stream:
        content = stream.read() if size is None else stream.read(size + 1)
        if size is not None and len(content) > size:
            content += stream.read(max_bytes + 1 - len(content))
    if max_bytes is not None and len(content) > max_bytes:
        raise ProtocolValidationError(f'protocol document exceeds {limit_label}: {path}')
    digest = sha256_bytes(content)
    if expected_sha256 is not None and digest != expected_sha256:
        raise ProtocolValidationError(f'document hash mismatch: {path}')
    return content, digest


def read_document(path, *, expected_sha256=None, max_bytes=8 * 1024 * 1024):
    """Parse a bounded YAML/JSON document; semantic validation stays with its owner."""
    import yaml
    from veriloggym.contracts import ProtocolValidationError
    content, digest = read_document_bytes(path, expected_sha256=expected_sha256, max_bytes=max_bytes)
    try:
        return parse_document(content.decode('utf-8'), path.suffix.lower() == '.json'), digest
    except (json.JSONDecodeError, yaml.YAMLError, UnicodeDecodeError) as exc:
        raise ProtocolValidationError(f'could not parse {path}: {exc}') from exc


def dump_yaml(document):
    import yaml
    return yaml.dump(document, Dumper=getattr(yaml, 'CSafeDumper', yaml.SafeDumper),
        allow_unicode=True, default_flow_style=False, sort_keys=False, width=100).encode('utf-8')


def sha256_bytes(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def sha256_file(path: Path) -> str:
    return sha256_chunks(iter_file_chunks(path))


def iter_file_chunks(path: Path, *, chunk_bytes=1024 * 1024):
    """Read file contents without retaining the whole payload."""
    if chunk_bytes <= 0:
        raise ValueError('chunk_bytes must be positive')
    with path.open('rb') as stream:
        yield from iter(lambda: stream.read(chunk_bytes), b'')


def sha256_chunks(chunks) -> str:
    digest = hashlib.sha256()
    for block in chunks:
        digest.update(block)
    return digest.hexdigest()


def fsync_directory(directory: Path) -> None:
    descriptor = os.open(directory, os.O_RDONLY | os.O_DIRECTORY)
    try:
        os.fsync(descriptor)
    finally:
        os.close(descriptor)


def atomic_write_bytes(path: Path, data: bytes, *, mode: int | None = None,
                       sync_directory: bool = False) -> None:
    atomic_write_chunks(path, (data,), mode=mode, sync_directory=sync_directory)


def atomic_write_chunks(path: Path, chunks, *, mode: int | None = None,
                        sync_directory: bool = False) -> None:
    """Publish bytes with replace, preserving the old file if writing fails.

    mode=None keeps mkstemp's private 0600 mode, as Registry writers historically
    did. Runtime explicitly requests its public metadata mode and directory
    fsync. This function does not authorize replacing immutable evidence.
    """
    import tempfile
    path.parent.mkdir(parents=True, exist_ok=True)
    descriptor, name = tempfile.mkstemp(prefix=f'.{path.name}.', dir=path.parent)
    temporary = Path(name)
    try:
        with os.fdopen(descriptor, 'wb') as stream:
            for data in chunks:
                stream.write(data)
            stream.flush()
            os.fsync(stream.fileno())
        if mode is not None:
            temporary.chmod(mode)
        os.replace(temporary, path)
        if sync_directory:
            fsync_directory(path.parent)
    finally:
        temporary.unlink(missing_ok=True)
