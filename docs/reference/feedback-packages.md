# Multi-file Feedback

This page describes how a trusted caller attaches extra files (logs, diffs,
waveform windows) to the Feedback a model receives, where the files are
published, how the model and the host read them, and how long they are kept.

The ordinary `VerilogGymDataset(...)(model, ...)` result contains `score`,
`text`, request/group/time and the trajectory. Advanced callers can also
supply `feedback_compositions={instance_id: policy_or_yaml_path}` to `Gym.run`
(or the Dataset convenience call); see the [public API](public-api.md).
Policies are copied before any model invocation.

## Composition policy

```yaml
schema_version: 1
keep-files: true
files:
  - path: result.json
    kind: feedback
    media_type: application/json
  - path: candidate.diff
    kind: candidate-diff
    media_type: text/plain
  - path: simulation.txt
    kind: execution-file
    media_type: text/plain
    operation: rtl-simulation
    source_path: logs/simulate-ascon.log
    disclosure: reviewed-public
    start_line: 1
    line_count: 30
```

Kinds are `feedback`, `text` (with a literal `text` field), `candidate-diff`,
`execution-file` and `vcd-window`. Composition is declarative, not an
arbitrary Python builder hook. It does not compute or change the score:
Collectors only collect facts, and the Task evaluators and aggregators own the
score.

Rules for execution sources:

- Each entry selects one relative regular file under `logs/`, `evidence/`,
  `artifacts/`, `waves/` or `manifests/`.
- A trusted caller must review disclosure; selecting an entire hidden
  testbench log is not automatically safe.
- The Agent cannot supply this policy, an arbitrary host path or a glob.
- Paths cannot collide (including case-only and file/directory prefix
  collisions), traverse upwards, or contain symlinks or special files.
- At most 32 entries; 8 MiB per source or file by default (configurable per
  entry with `max_bytes`, up to 64 MiB); 64 MiB per published bundle.

## Published files

Files are atomically published in the source Record:

```text
feedback/
  configurations/<eda-run-id>.json
  public/<feedback-id>.json        # score/text projection
  public/<feedback-id>/
    manifest.json                 # immutable identities, hashes and availability
    files/<configured paths>
    cleanup.json                  # only if public copies have been collected
```

Manifest entries record media type, byte size and hash, source kind, and the
Execution and Configuration hash where applicable. The manifest binds the
Instance definition, candidate, request, Record, EDA Run and round.

A failed or missing trace is reported as `not-produced`, `not-applicable`,
`unavailable` or `corrupt`, never as an empty successful waveform. If
publication fails, the private source outputs are kept for debugging, and any
stage or Scope Feedback already produced stays on disk.

## Waveform windows

A `vcd-window` entry additionally requires `signals` (exact original
hierarchical names), `start_tick`, `end_tick` and `case_id`. It projects a
native ASCII VCD onto only the selected signals and window, with generic
public names and a correct initial state. The manifest records the original
and public names, widths, timescale, effective window and source hash. Missing
signals or an invalid waveform give `corrupt`.

The OpenTitan ASCON RTL Task provides an opt-in `verilator-vcd.py` runner. It
checks the pinned parent runner and native core, switches only the
Execution-local core from FST to VCD with trace depth 2, and enables native
`--trace`. Default Configurations and their certificates do not use it. Only
`TOP.clk_i` and `TOP.rst_ni` have been reviewed for public disclosure; review
any other signal before selecting it. The full native VCD stays private.

FST files and images can be attached only as explicitly reviewed binary
files. FST filtering, format conversion, rendering and multimodal model input
are not implemented.

## Reading attachments

Enabling composition also enables Feedback history access for that item. A
model can use `/tools/feedback.py list`, `files FEEDBACK_ID` and
`file FEEDBACK_ID FILENAME`, or `FeedbackClient.list_files/read_file`.

- Only explicitly granted ancestors of the same request and item are mounted,
  file by file, read-only.
- Descendants do not duplicate attachment bytes or expose Record directories.
- Text is returned in full as UTF-8; binary is returned in full as base64.

The host can read files without knowing internal paths:

```python
from veriloggym import get_feedback_files, read_feedback_file, collect_feedback_files

manifest = get_feedback_files(run.request_id, item_index=0, round_index=0,
                              workspaces_root=store)
content = read_feedback_file(run.request_id, "candidate.diff", item_index=0,
                             round_index=0, workspaces_root=store)
```

## Retention

Public copies are kept permanently by default (`keep-files: true`, no TTL).

- Optional `retention_seconds` starts at that Scope Feedback's creation time.
- `keep-files: false` requests removal after the *whole request* finishes.
- An expired TTL is still pinned while any round or item is active.
- Immediate garbage collection runs after batch publication; later expiry
  requires an explicit `collect_feedback_files(request_id, workspaces_root=store)`.
  No background daemon is involved.
- Manifests and score/text never expire here. Deleted bytes return an explicit
  `deleted` state.
- Failed requests without final batch Feedback are conservatively retained;
  cleanup does not guess process liveness.

The Boolean retention policies for raw EDA outputs are independent of this
one. With composition, source cleanup is deferred until the public projection
is published and dependencies have consumed their artifacts. The publication context, composition
and successful receipt are persisted under the Run state directory. Recovery
reuses that receipt before retrying cleanup; it never rebuilds public copies
from deleted raw outputs.

Receipt reuse checks the current source, public projection and bundle manifest
once in the same call, including composition, identity and file count. History
authorization reuses that call's checked manifest for file-state checks; a
later query or Agent mount reads and verifies the files again.

Each stage produces its own Feedback before Scope aggregation. This is
not a remote attachment service or a persistent supervisor.
