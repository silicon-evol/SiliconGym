# Records and candidates

A Record holds one candidate answer for a Workspace: the files the model edits,
the sealed candidate snapshot and every EDA Run made on it. This page covers
the candidate workflow (edit, seal, validate), fork and replay, and the on-disk
Workspace layout. Commands run from the repository root.

## Candidate workflow

Create a format-6 Workspace and a draft Record:

```bash
WORK_ID="$(scripts/create_work.sh async_fifo async_fifo rtl reference)"
RECORD_ID="$(scripts/create_record.sh "$WORK_ID")"
```

The model edits only:

```text
workspaces/<work-id>/records/<record-id>/runfiles/
```

Managed integrations should hold the Record's editor lease while invoking the
agent or editor:

```bash
scripts/with_record_edit_lock.sh "$WORK_ID" "$RECORD_ID" -- MODEL_COMMAND
```

After editing, seal the Record:

```bash
CANDIDATE_HASH="$(scripts/seal_record.sh "$WORK_ID" "$RECORD_ID")"
```

Sealing does all of the following while holding the Record's editor lease and
metadata lock. Different Records may be edited concurrently.

1. Ends the Agent write session.
2. Fingerprints the complete candidate tree, including invalid names, symbolic
   links and special files, in `candidate/candidate-tree.tsv`.
3. Writes a byte-sorted regular-file `candidate/candidate-files.tsv` for
   candidate materialization and diff tooling.
4. Derives the parent/child `candidate/candidate-diff.tsv` and
   `candidate/candidate.diff`.
5. Makes `runfiles/` read-only.
6. Rehashes the frozen complete tree.
7. Atomically changes `record.yaml` from `draft` to `sealed`.

Sealing is unconditional with respect to candidate quality. The Task validator
runs later, as a separate pre-Operation gate. Missing required files, extra
files, symbolic links, special files or a validator rejection produce
`candidate_failure`, score 0 and Scope Feedback, without materializing an
Execution worktree or invoking an EDA runner. Only failure to obtain a
consistent snapshot or to persist the protocol state can prevent sealing.

### Edit-time resource limits

Resource validation is separate from sealing. Managed edits use the durable
process monitor, per-process address-space/file/descriptor limits and a bound
on the Agent's `/tmp` tmpfs. Defaults are 64 MiB per file, 256 MiB per
candidate, 4096 entries, 256 open files, 64 MiB tmpfs and 1 GiB process
address space. `Gym(resource_limits={...})` is the advanced override; the
effective values are saved in the request and in `.state/model-run.yaml`. They
do not constrain the external trainer, GPU inference server or optimizer, and
these per-process limits alone give no Agent-wide cgroup memory/PID guarantee.
The default bubblewrap executor rejects Docker-only group limits rather than
claiming to enforce them; use `address_space_bytes` for its per-process bound.

Interactive Bash instead uses one managed Docker container for the whole round,
including idle time between commands. Docker applies memory/PID limits, and
only public Record-local paths are mounted. Model-side compilation and
simulation are ordinary commands and do not seal a Record. The trainer's end
event stops the container and confirms cleanup before formal evaluation is
queued. No editing container is created for externally submitted Direct
completions. Formal EDA evaluation does not use this container; it runs in its
own Executions.

Directory size/count and free-space checks are **sampled soft guards**, not
filesystem quotas. On an observed limit breach the owned edit process group is
stopped, the complete remaining candidate is sealed, and a separate resource
failure skips EDA and returns zero. The model summary records the limit, its
configured value and the observation. A missing filesystem safety reserve is
reported as an infrastructure fact, not a fabricated RTL error.

External text completions are checked before candidate files are created. A
resource-budget rejection seals the actual empty capture and records the
rejection alongside the original submitted response and submission digest; it
never labels a truncated candidate as the full submitted answer. The separate
2 MiB transport/admission limit rejects oversized requests before any
mutation. Reopening a completion session requires its frozen budget.

### Inventory, diff and validator

Candidate inventory and hash writing is streaming. Above 4096 entries, sorting
uses a temporary on-disk index rather than an in-memory list of the whole
tree. All entries and bytes still participate in the hash encoding. Hashing
huge files is linear in their size; there is no sampled-hash shortcut.

The text diff is a bounded presentation: 256 KiB per input, 256 KiB of output
and a 2-second tool budget. Omitted text is explicitly marked `partial`, with
the reason; the change TSV and candidate hashes remain complete. A partial diff
does not invalidate a candidate or affect EDA scoring.

The validator receives the immutable `RUNFILES_DIR` and the output path list as
arguments, plus a minimal environment containing `VG_REPO_ROOT`,
`VG_TASK_DIR`, `VG_INSTANCE_DIR` and `VG_CANDIDATE_MAP` (pointing to the
Runtime-generated Workspace `.state/candidate-map.tsv`). It does not inherit
arbitrary host secrets or need to reconstruct the selected Instance from a
Task-level path.

Every later Execution verifies the sealed candidate again. The permissions are
defence in depth; isolation from an unrestricted host process belongs to the
agent/container boundary.

## Fork and replay

A normal child stays on its parent's trajectory unless a new trajectory is
requested:

```bash
CHILD_ID="$(scripts/create_record.sh "$WORK_ID" --parent "$RECORD_ID")"
BRANCH_ID="$(scripts/fork_record.sh "$WORK_ID" "$RECORD_ID")"
```

Both require a sealed parent. They copy only manifest-listed candidate files
into a new writable draft Record. Parent files, logs, oracle and Executions are
never modified or inherited.

Replay creates a new branch, immediately seals the identical candidate, and
prepares a fresh EDA Run with fresh Execution IDs:

```bash
scripts/replay_record.sh "$WORK_ID" "$RECORD_ID"
scripts/replay_record.sh "$WORK_ID" "$RECORD_ID" \
  --scope rtl-simulation,synthesis
```

Replay does not dispatch EDA tools by itself. It creates the causally separate
Record/EDA Run that the Scheduler can then inspect or resume (see
[EDA Runs and Executions](executions.md)).

## Runtime layout

```text
workspaces/<work-id>/
├── workspace.yaml                      # sole identity; Boolean retention_defaults
├── .state/                             # rollout.yaml; item-failure.yaml on error
└── records/<record-id>/
    ├── record.yaml                     # sole identity, lineage and checkpoint state
    ├── agent/
    │   ├── files/                      # only this subtree is mounted at /task
    │   ├── source/                     # copies of Instance-declared public ranges; /source RO
    │   ├── scratch/                    # /scratch RW; not candidate, not inherited
    │   └── access.tsv                  # Runtime-only; only Record-local mounts
    ├── runfiles/                        # writable only while draft
    ├── sealing/<eda-run-id>/            # pre-Operation validation evidence
    ├── candidate/
    │   ├── candidate-files.tsv         # safe regular-file manifest, written at seal
    │   ├── candidate-tree.tsv          # complete tree, including invalid entries
    │   ├── candidate-diff.tsv          # parent/child change index; child only
    │   └── candidate.diff              # parent/child text diff; child only
    ├── executions/
    │   ├── runs.tsv                    # append-only EDA Run control/event index
    │   ├── plans/<eda-run-id>.yaml      # frozen resolved DAG
    │   ├── keep-policies/<eda-run-id>.yaml
    │   ├── rtl-simulation/<execution-id>/
    │   ├── synthesis/<execution-id>/
    │   └── implementation/<execution-id>/
    ├── feedback/<eda-run-id>.yaml       # terminal Scope Feedback
    └── .state/                         # model-run.yaml for managed model calls
```

`workspace.yaml` and `record.yaml` are the only identity documents. Workspace
retention defaults are embedded in `workspace.yaml`; each invocation still
freezes its effective Boolean policy in `executions/keep-policies/`. Optional
caller Configuration snapshots live in
`executions/plans/<eda-run-id>/custom-configurations/<operation>.yaml`.

Each Record receives its own snapshot of the published Instance's
`agent-files/` directory as `agent/files/`. `agent/access.tsv` is never part of
the `/task` mount. Source copies are created once per Record, not once per Bash
action; they are declared in the Instance's Agent interface, with no second
public-source configuration. Neither original assets nor private manager state
are mounted to Agent commands. Action intent/result files live under
`.state/agent-edit/` and are queried through the verified public trajectory.

There is no Workspace-level `runfiles/` and no EDA output directly under the
Record. An EDA Run is a logical control identity, not an artifact-owning
directory; all Operation outputs belong to Executions.
