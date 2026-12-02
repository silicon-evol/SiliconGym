#!/usr/bin/env python3
"""Stdlib-only reader for a Runtime-granted, read-only /feedback view.

This file is also mounted alone as /tools/feedback.py; it must not import the
Gym, a Registry, a model, or an EDA library. The mount grant is the authority,
not a feedback ID, host path, environment variable, or trajectory handle.
"""

from __future__ import annotations

import argparse
import base64
import hashlib
import json
import math
import re
import stat
from pathlib import Path

FEEDBACK_ID = re.compile(r"feedback-[0-9a-f]{24}\Z")
IDENTIFIER = re.compile(r"[A-Za-z0-9][A-Za-z0-9_.-]*\Z")
SHA256 = re.compile(r"[0-9a-f]{64}\Z")
ENTRY_KEYS = {"feedback_id", "record_id", "eda_run_id", "round_index", "sha256", "scope_sha256", "availability", "reason"}
INDEX_KEYS = {"schema_version", "request_id", "work_id", "record_id", "instance_id", "definition_sha256", "round_index", "tool_sha256", "entries"}
PUBLIC_KEYS = {"schema_version", "feedback_id", "request_id", "work_id", "record_id", "eda_run_id", "round_index", "created_at", "score", "text"}


class _Invalid(ValueError):
    pass


def _require(condition):
    if not condition:
        raise _Invalid("invalid public feedback")


def _matches(pattern, value):
    return isinstance(value, str) and pattern.fullmatch(value) is not None


def _unique(pairs):
    result = {}
    for key, value in pairs:
        _require(key not in result)
        result[key] = value
    return result


def _json(data):
    return json.loads(data, object_pairs_hook=_unique,
                      parse_constant=lambda _: (_ for _ in ()).throw(_Invalid("non-finite JSON")))


def _read(root, relative, *, max_bytes=8 * 1024 * 1024):
    # Relative names are generated here, never supplied by a caller or JSON.
    path = Path(root).absolute()
    for component in (*reversed(path.parents), path):
        _require(not component.is_symlink())
    for component in Path(relative).parts:
        path = path / component
        _require(not path.is_symlink())
    _require(stat.S_ISREG(path.lstat().st_mode))
    with path.open('rb') as stream:
        _require(path.stat().st_size <= max_bytes)
        data = stream.read(max_bytes + 1)
    _require(len(data) <= max_bytes)
    return data


class FeedbackClient:
    """Read only a granted local view. A host caller must supply a trusted root.

    The Agent CLI always uses /feedback and accepts IDs only. This reader is
    not a host authorization service and never resolves arbitrary Record IDs.
    """

    def __init__(self, directory: str | Path = "/feedback"):
        self.directory = Path(directory)

    def _index(self):
        index = _json(_read(self.directory, "history.json"))
        _require(isinstance(index, dict) and set(index) == INDEX_KEYS and type(index["schema_version"]) is int and index["schema_version"] == 1)
        for name in ("request_id", "work_id", "record_id", "instance_id"):
            _require(_matches(IDENTIFIER, index[name]))
        for name in ("definition_sha256", "tool_sha256"):
            _require(_matches(SHA256, index[name]))
        _require(type(index["round_index"]) is int and index["round_index"] >= 0 and isinstance(index["entries"], list))
        seen, sources = set(), set()
        for entry in index["entries"]:
            _require(isinstance(entry, dict) and ENTRY_KEYS <= set(entry) and not set(entry) - ENTRY_KEYS - {"bundle", "file_states", "request_failure"})
            if "bundle" in entry:
                _require(isinstance(entry["bundle"], dict) and set(entry["bundle"]) == {"sha256", "file_count"})
                _require(_matches(SHA256, entry["bundle"]["sha256"]) and type(entry["bundle"]["file_count"]) is int
                         and 1 <= entry["bundle"]["file_count"] <= 32)
                _require(isinstance(entry.get("file_states", {}), dict))
            _require(_matches(FEEDBACK_ID, entry["feedback_id"]) and entry["feedback_id"] not in seen)
            _require(_matches(IDENTIFIER, entry['record_id']))
            if 'request_failure' in entry:
                ref = entry['request_failure']
                _require(isinstance(ref, dict) and set(ref) == {'request_id', 'work_id', 'record_id', 'candidate_state_sha256', 'call_id', 'sha256'})
                _require(_matches(IDENTIFIER, ref['call_id']))
                _require(entry['eda_run_id'] is None and entry['scope_sha256'] is None and 'bundle' not in entry)
                _require(all(ref[key] == index[key] for key in ('request_id', 'work_id')) and ref['record_id'] == entry['record_id'])
                _require(all(_matches(SHA256, ref[key]) for key in ('sha256', 'candidate_state_sha256')))
            else:
                _require(_matches(IDENTIFIER, entry['eda_run_id']) and _matches(SHA256, entry['scope_sha256']))
            source = (entry["record_id"], entry["eda_run_id"], entry.get('request_failure', {}).get('call_id'))
            _require(source not in sources and entry["record_id"] != index["record_id"])
            _require(_matches(SHA256, entry['sha256']))
            number = entry["round_index"]
            _require(type(number) is int and number >= 0)
            expected_reason = {"available": None, "unavailable": "missing", "corrupt": "integrity"}
            _require(isinstance(entry["availability"], str) and entry["availability"] in expected_reason)
            _require(entry["reason"] == expected_reason[entry["availability"]])
            seen.add(entry["feedback_id"])
            sources.add(source)
        return index

    def _entry(self, index, entry):
        identity = entry["feedback_id"]
        if entry["availability"] != "available":
            return {"status": entry["availability"], "feedback_id": identity, "reason": entry["reason"]}
        try:
            data = _read(self.directory, f"history/{identity}.json")
            _require(hashlib.sha256(data).hexdigest() == entry["sha256"])
            feedback = _json(data)
            _require(isinstance(feedback, dict) and PUBLIC_KEYS <= set(feedback) and not set(feedback) - PUBLIC_KEYS - {"bundle", "score_range", "request_failure"})
            _require(feedback.get('request_failure') == entry.get('request_failure'))
            _require(feedback.get("bundle") == entry.get("bundle"))
            _require(type(feedback["schema_version"]) is int and feedback["schema_version"] == 1)
            for name in ("request_id", "work_id"):
                _require(feedback[name] == index[name])
            for name in ("feedback_id", "record_id", "eda_run_id", "round_index"):
                _require(type(feedback[name]) is type(entry[name]) and feedback[name] == entry[name])
            # This file is also a standalone sandbox tool, without repo imports.
            limits = feedback.get("score_range", {"minimum": 0, "maximum": 1})
            _require(isinstance(limits, dict) and set(limits) == {"minimum", "maximum"})
            _require(limits["minimum"] == 0 and type(limits["maximum"]) in (int, float)
                     and math.isfinite(limits["maximum"]) and limits["maximum"] > 0)
            _require(type(feedback["score"]) in (int, float) and math.isfinite(feedback["score"])
                     and 0 <= feedback["score"] <= limits["maximum"])
            _require(isinstance(feedback["text"], str) and len(feedback["text"]) > 0)
            _require(isinstance(feedback["created_at"], str) and len(feedback["created_at"]) > 0)
            return {"status": "ok", "feedback": feedback}
        except FileNotFoundError:
            return {"status": "unavailable", "feedback_id": identity, "reason": "missing"}
        except (OSError, ValueError, TypeError, KeyError, OverflowError):
            return {"status": "corrupt", "feedback_id": identity, "reason": "integrity"}

    def list_feedback(self):
        """List authorized entries oldest first, without exposing score/text."""
        try:
            index = self._index()
            items = []
            for entry in index["entries"]:
                result = self._entry(index, entry)
                items.append({**{key: entry[key] for key in ("feedback_id", "record_id", "eda_run_id", "round_index")},
                              "availability": "available" if result["status"] == "ok" else result["status"],
                              "reason": result.get("reason")})
            return {"status": "ok", "items": items}
        except FileNotFoundError:
            return {"status": "unavailable", "reason": "history-not-provided"}
        except (OSError, ValueError, TypeError, KeyError, OverflowError):
            return {"status": "corrupt", "reason": "invalid-history"}

    def read_feedback(self, feedback_id: str):
        """Return full authorized score/text, or an explicit non-score status."""
        if not _matches(FEEDBACK_ID, feedback_id):
            return {"status": "denied", "reason": "not-authorized"}
        try:
            index = self._index()
            entry = next((row for row in index["entries"] if row["feedback_id"] == feedback_id), None)
            if entry is None:
                # Unknown, sibling and cross-Workspace IDs are indistinguishable.
                return {"status": "denied", "reason": "not-authorized"}
            return self._entry(index, entry)
        except FileNotFoundError:
            return {"status": "unavailable", "reason": "history-not-provided"}
        except (OSError, ValueError, TypeError, KeyError, OverflowError):
            return {"status": "corrupt", "reason": "invalid-history"}

    def list_files(self, feedback_id: str):
        """Only files in a pinned, authorized manifest; no directory enumeration."""
        result = self.read_feedback(feedback_id)
        if result["status"] != "ok":
            return result
        reference = result["feedback"].get("bundle")
        if reference is None:
            return {"status": "unavailable", "reason": "files-not-provided"}
        try:
            index = self._index()
            entry = next(item for item in index["entries"] if item["feedback_id"] == feedback_id)
            data = _read(self.directory, f"history/{feedback_id}/manifest.json")
            _require(hashlib.sha256(data).hexdigest() == reference["sha256"])
            manifest = _json(data)
            for name in ("request_id", "work_id", "record_id", "eda_run_id", "round_index", "feedback_id"):
                _require(manifest[name] == result["feedback"][name])
            _require(manifest["schema_version"] == 1 and isinstance(manifest["files"], list)
                     and len(manifest["files"]) == reference["file_count"])
            files = []
            names = set()
            for row in manifest["files"]:
                name = row["path"]
                _require(isinstance(name, str) and "\\" not in name and "\x00" not in name
                         and all(part not in {"", ".", ".."} for part in name.split("/")) and name.casefold() not in names)
                names.add(name.casefold())
                _require(name in entry["file_states"])
                states = {"available", "unavailable", "corrupt", "not-produced", "not-applicable", "deleted"}
                _require(row["availability"] in states and entry["file_states"][name] in states)
                if row["availability"] == "available":
                    _require(_matches(SHA256, row["sha256"]) and type(row["size_bytes"]) is int and 0 <= row["size_bytes"] <= 67108864)
                files.append({**row, "availability": entry["file_states"][name]})
            return {"status": "ok", "feedback_id": feedback_id, "files": files}
        except FileNotFoundError:
            return {"status": "unavailable", "reason": "manifest-missing"}
        except (OSError, ValueError, TypeError, KeyError, OverflowError):
            return {"status": "corrupt", "reason": "invalid-file-manifest"}

    def read_file(self, feedback_id: str, filename: str):
        listed = self.list_files(feedback_id)
        if listed["status"] != "ok":
            return listed
        row = next((item for item in listed["files"] if item["path"] == filename), None)
        if row is None:
            return {"status": "denied", "reason": "not-authorized"}
        if row["availability"] != "available":
            return {"status": "unavailable" if row["availability"] != "corrupt" else "corrupt",
                    "reason": row["availability"]}
        try:
            data = _read(self.directory, f"history/{feedback_id}/files/{filename}", max_bytes=row['size_bytes'])
            _require(len(data) == row["size_bytes"] and hashlib.sha256(data).hexdigest() == row["sha256"])
            if row["media_type"].startswith("text/") or row["media_type"] in {"application/json", "application/x-ndjson"}:
                content, encoding = data.decode("utf-8"), "utf-8"
            else:
                content, encoding = base64.b64encode(data).decode(), "base64"
            return {"status": "ok", "feedback_id": feedback_id, "file": row, "encoding": encoding, "content": content}
        except FileNotFoundError:
            return {"status": "unavailable", "reason": "file-missing"}
        except (OSError, ValueError, TypeError, KeyError, OverflowError):
            return {"status": "corrupt", "reason": "file-integrity"}


def main():
    parser = argparse.ArgumentParser(description="Read the Runtime-granted /feedback history; no host paths or EDA calls.")
    commands = parser.add_subparsers(dest="command", required=True)
    commands.add_parser("list")
    read = commands.add_parser("read")
    read.add_argument("feedback_id")
    files = commands.add_parser("files")
    files.add_argument("feedback_id")
    file = commands.add_parser("file")
    file.add_argument("feedback_id")
    file.add_argument("filename")
    args = parser.parse_args()
    client = FeedbackClient()
    if args.command == "list":
        result = client.list_feedback()
    elif args.command == "files":
        result = client.list_files(args.feedback_id)
    elif args.command == "file":
        result = client.read_file(args.feedback_id, args.filename)
    else:
        result = client.read_feedback(args.feedback_id)
    print(json.dumps(result, ensure_ascii=False, allow_nan=False))
    return {"ok": 0, "denied": 3, "unavailable": 4, "corrupt": 5}[result["status"]]


if __name__ == "__main__":
    raise SystemExit(main())
