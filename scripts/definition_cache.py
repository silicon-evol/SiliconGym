"""Process-local cache of compiled, content-verified definition closures.

This does not cache candidate trees or mutable execution state. Every hit
re-reads all input bytes and checks file types/modes. It avoids rebuilding the
same reference graph, inherited configurations and semantic joins. Directory
discovery can be supplied for implicit input membership checks.
"""

try:
    from _bootstrap import register_script_module
except ModuleNotFoundError:
    from veriloggym._runtime._bootstrap import register_script_module
register_script_module(__name__, __file__)
from collections import OrderedDict
import copy
import hashlib
from functools import lru_cache
import os
from pathlib import Path
import stat
import threading


@lru_cache(maxsize=256)
def _lexical_layout(paths, working_directory):
    """Reuse only path arithmetic, NEVER filesystem contents or safety checks.

    Normalize the same input names once, including their working directory.
    Replacements do not change these names; every type/byte check stays fresh.
    """
    files = tuple(sorted({Path(working_directory, path) for path in paths}))
    return files, tuple(sorted({parent for path in files for parent in path.parents}))


def _fingerprint(paths):
    # Never infer safety from a leaf alone. A replaced ancestor can redirect
    # an unchanged filename; disable this optimization for symbolic ancestry.
    try:
        paths, parents = _lexical_layout(tuple(paths), os.getcwd())
        for parent in parents:
            if not stat.S_ISDIR(parent.lstat().st_mode):
                return None
        rows = []
        for path in paths:
            before = path.lstat()
            if not stat.S_ISREG(before.st_mode):
                return None
            digest = hashlib.sha256()
            with path.open('rb') as stream:
                for chunk in iter(lambda: stream.read(1024 * 1024), b''):
                    digest.update(chunk)
            after = path.lstat()
            if (before.st_dev, before.st_ino, before.st_mode, before.st_size,
                    before.st_mtime_ns, before.st_ctime_ns) != (
                    after.st_dev, after.st_ino, after.st_mode, after.st_size,
                    after.st_mtime_ns, after.st_ctime_ns):
                return None
            rows.append((str(path), after.st_mode, after.st_size, digest.digest()))
        return tuple(rows)
    except OSError:
        return None


class ContentClosureCache:
    def __init__(self, max_entries=64):
        self.limit = max_entries
        self.entries = OrderedDict()
        self.lock = threading.RLock()

    def clear(self):
        with self.lock:
            self.entries.clear()

    def resolve(self, key, build, paths, discover=lambda: ()):
        with self.lock:
            cached = self.entries.get(key)
            if cached is not None:
                self.entries.move_to_end(key)
        if cached is not None:
            value, fixed, membership, fingerprint = cached
            current_membership = tuple(sorted(set(discover())))
            if current_membership == membership and _fingerprint((*fixed, *membership)) == fingerprint:
                return copy.deepcopy(value)
        # No cache lock is held across filesystem reads or graph compilation.
        value = build()
        fixed = tuple(sorted(set(paths(value))))
        membership = tuple(sorted(set(discover())))
        before = _fingerprint((*fixed, *membership))
        if before is None:
            return value
        # Bind the compiled object to observed bytes, not a later snapshot of
        # potentially changed files. An unstable closure is never cached.
        value = build()
        final_fixed = tuple(sorted(set(paths(value))))
        final_membership = tuple(sorted(set(discover())))
        after = _fingerprint((*final_fixed, *final_membership))
        if (fixed, membership, before) == (final_fixed, final_membership, after):
            with self.lock:
                self.entries[key] = (copy.deepcopy(value), fixed, membership, after)
                self.entries.move_to_end(key)
                while len(self.entries) > self.limit:
                    self.entries.popitem(last=False)
        return value
