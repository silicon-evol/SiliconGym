# Public API

This page is the reference for the SiliconGym Python API: `VerilogGymDataset`,
`Gym`, `ExternalCompletionSession`, the request and trajectory readers, storage
limits, remote submissions, Agent editing, failure semantics and the optional
Hugging Face data view. Commands and relative paths assume the repository root
as the working directory. For terms such as Instance, Workspace, Record and
Scope, see [Concepts](../concepts.md).

## Dataset-like facade

Model-training integrations use the Python facade rather than the low-level
lifecycle scripts described in [Records](records.md) and
[Executions](executions.md):

```python
from veriloggym import CommandModelAdapter, VerilogGymDataset, Gym, load_request, load_trajectory

dataset = VerilogGymDataset(
    "data/datasets/codev-r1-starter/dataset.yaml"
)
model = CommandModelAdapter(
    "trainer-adapter",
    ("python3", "-m", "my_installed_model_adapter"),
)

batch = dataset.sample(
    split="train",
    batch_size=1,
    seed=42,
    batch_index=0,
)
gym = Gym()
run = gym.run(
    model=model,
    batch=batch,
    max_rounds=2,
    jobs=2,
    feedback_options={"include_candidate_diff": True},
)
feedback = run.feedback
request_id = run.request_id  # identifies this call, not the deterministic sample
request = gym.get_request(request_id)
handle = run.trajectories[0]  # JSON-serializable; does not contain a host path
trajectory = gym.get_trajectory(handle, include_diff=True)
# In another process, with the same configured Workspace store:
trajectory = load_trajectory(handle, include_diff=True)
request = load_request(request_id)
```

`Dataset` is an alias of `VerilogGymDataset`.

`load_request` and `load_trajectory` read persisted state directly
(`veriloggym/request_store.py` and `veriloggym/trajectory.py`). They do not
construct `Gym` or load the Scheduler, environment provisioning or the
background EDA owner. They work without the current Dataset or Registry and
never modify stored bytes. Importing the Dataset class or the public data types
does not load execution modules either.

Candidate-edit budgets are set with `Gym(resource_limits={...})`; EDA budgets
belong to the Configuration's `parameters.resource_limits`. Both are frozen and
auditable; they are not training hyperparameters. See
[Record resource handling](records.md) and
[EDA resource budgets](executions.md#resource-budgets) for enforced scopes,
soft-guard limitations and Qualification invalidation.

## Storage limits

An optional cumulative storage budget belongs to the host, not the Instance:

```python
gym = Gym(workspaces_root="workspaces", storage_limits={
    "workspace_bytes": 100 * 1024**3,  # whole-root logical file bytes
    "entries": 1_000_000,              # files, directories and links
    "min_free_bytes": 10 * 1024**3,    # reserve on the containing filesystem
})
```

- `storage_limits` is disabled by default; without it no monitor is started.
- With limits, the first managed write starts one independent monitor process
  per Workspace root. Its frozen policy, identity, heartbeat and latched stop
  reason live under the private `.storage-monitor/` directory; there is no
  separate usage database.
- Foreground submission and start checks read only monitor health, the stop
  latch and free-space safety. They do not read retained history or open a
  shared usage transaction.
- Queries do not start, restart or wait for the monitor.

### Measurement

Managed lifecycle hooks publish dirty/active notices for the current unit.
Background measurement updates each Record's private
`.state/storage-usage.json` and separate, nonoverlapping Request, control and
cache receipts.

- Measurements count logical file bytes (sparse files at their logical size)
  and directory/link entries, without following symbolic links.
- Failed writes and partial deletions are counted with their actual residue.
- While a known writer is active, only its current unit is resampled.
  Completed units are not walked again.
- The monitor keeps only derived per-unit counts in memory and updates totals
  for dirty/active units; stable unit and receipt directories are not
  enumerated on every pass.
- At startup and every fifteen seconds, an audit rebuilds and validates the
  totals from all durable receipts and monitoring metadata, without walking
  retained artifacts. The in-memory cache is not a second ledger and is
  discarded on any update fault.
- Snapshots are approximate during concurrent writes; a dirty notice published
  during a measurement is kept for the next pass. This is not a filesystem
  hard quota.

### Faults and stops

The monitor samples every second and publishes a heartbeat every two seconds.
Missing or corrupt live state, or a heartbeat lost for fifteen seconds, is an
explicit fault, never zero usage. Unexplained changes to a settled receipt are
detected by the next complete receipt audit.

A soft limit or monitor fault latches a private stop reason bound to the root:

- New work is refused. Existing durable commands observe the stop through their
  normal cancellation and resource checks.
- Completed results are not rewritten. A running or queued command keeps its
  terminal receipt and a private `storage_stop` cause. Request admission
  failures use the sanitized fault path, not a fabricated candidate reward.
- Monitor lag and already admitted writes can overshoot the limit. Physical
  ENOSPC may still prevent diagnostic persistence.
- No history is deleted automatically.

### Registering existing data

A nonempty root without monitoring metadata requires explicit offline
registration; it is not scanned automatically on admission, restart or service
close. For immutable retained history, stop writers and register genuine
premeasured logical statistics, including the top-level unit directory:

```python
from veriloggym._runtime import storage_accounting as storage

storage.register_existing("workspaces", "retained-history",
    bytes=measured_logical_bytes, entries=measured_entries,
    source={"kind": "trusted-offline-stat", "measurement": "offline-run-id"},
    limits=gym.storage_limits)
storage.finish_import("workspaces")
```

This opaque history receipt is stored outside the retained subtree and is never
remeasured automatically. It registers usage; it is not a Qualification.
Manual or low-level writes outside the managed hooks also need explicit offline
remeasurement or registration; they are not observed as a real-time quota.

The root policy cannot change through a new Request, and cleanup or restart
does not clear a stop. To continue after a latched stop, use an explicitly
maintained root or a new root. Terminal requests and trajectories remain
queryable while new work is refused.

## Detached EDA execution and recovery

Default EDA execution runs under a detached local owner, so a disconnected
foreground client does not kill the active EDA. Advanced callers can reconnect
using identities already present in the trajectory (no Execution path is
needed):

```python
eda_handle = {
    "work_id": handle["work_id"],
    "record_id": handle["terminal_record_id"],
    "eda_run_id": trajectory["records"][-1]["eda_runs"][-1]["eda_run_id"],
}
state = gym.query_eda(eda_handle)
result = gym.recover_eda(eda_handle)  # same job/result, not another EDA invocation
# gym.cancel_eda(eda_handle)         # explicit stop, numeric infrastructure/0
```

Recovery covers EDA, its Feedback publication and cleanup. It does not cover the
caller's model-generation loop or optimizer. A foreground request journal can
therefore still show a last-observed `running` after its creator exits; query or
recover the associated EDA instead of treating the journal as evidence that a
process is alive. See
[execution recovery](executions.md#durable-local-execution-and-recovery).

## Ordered selection for external trainers

When an external trainer already owns the sampling order, use
`dataset.select(split="train", instance_ids=ordered_ids, batch_index=0)` instead
of sampling a second time:

- The supplied order is preserved; split membership, definition and
  qualification are checked. Configured EDA sidecar choices still apply.
- It does not start a model or EDA.
- An ordered batch records `selection_mode: ordered` and `sampling_seed: null`.
- IDs must be unique within one batch; repeated sampling occurrences can use
  separate sessions. Native trainer group IDs identify occurrences, not
  Instance IDs.

## External completion sessions

`ExternalCompletionSession` lets an external trainer submit completions it
generated itself. It has two modes:

- **Selected-branch** (default): the trainer explicitly selects one completed
  candidate/call per item.
- **Independent** (`completion_mode="independent"`): every accepted
  candidate/call has its own committed, queryable result. `finish_context()`
  ends admission once its active calls settle, with no model-round grid, group
  Feedback, synthetic reward or selected winner. The training adapter alone
  validates and joins its expected slots and final token identities.

Reopen a session with `ExternalCompletionSession.reopen(gym=...,
request_id=...)`. Resubmit identical inputs to query or recover the same
Records, then call `close()` after all evaluation threads finish. Reopening does
not recover an external optimizer. Trainer-specific adapters and optimizer
checkpoints are not part of this API; the
[remote adapter](#single-user-remote-direct-submissions) uses the same
candidate-evaluation boundary.

### Public input export

`session.export_inputs(max_bytes=8 * 1024**2, max_files=4096)` produces a
public UTF-8 input projection on the EDA side. A trainer can consume it without
loading the private Registry, source tree or Instance definitions.

- It includes only declared Agent files, published `/source/` context,
  candidate contracts and batch identities. Frozen private `eda_config`
  selections are excluded.
- Each file's contents and hash come from the same bounded read. Symbolic path
  components, special files and non-UTF-8 files are rejected.
- The limits count cumulative file bytes and entries across the batch,
  including repeated inputs for different items. They do not describe the size
  of an encoded network frame.
- Large public contexts require explicit budgets or a separate bounded
  transfer; this projection is not a network transport.

### Capture, seal and evaluation

External completion separates capture/seal from evaluation:

```python
candidate = session.submit_candidate(**completion)  # Complete files; always seal.
result = session.evaluate_candidate(candidate)      # Default EDA Scope + Feedback.
```

`candidate` contains `request_id`, `submission_id` and `payload_sha256`. It is
bound to the admitted submission, not to an arbitrary Record path. Capture
creates no EDA Run and does not decide whether the candidate satisfies the
Task. Empty or illegal candidates are preserved and produce failure Feedback
when evaluated. After reopening the session, `evaluate_candidate(candidate)`
needs no candidate upload. Its implicit call ID is `default`: retrying that call
reads or recovers the same result rather than dispatching another Run.

- `evaluate(**completion)` composes these two calls.
- `begin_edit` adds Bash actions on the same draft. `edit.seal(finish_id=...)`
  stops managed writers and returns the same kind of candidate handle without
  running EDA. `edit.finish(...)` composes seal with `evaluate_candidate`.
- None of these calls ends the context; `finish_item` and `finish_context` do
  that explicitly. Completed item selections survive reconnect even while other
  items are pending.

### Named evaluation calls

The trusted Python boundary supports named intermediate calls on the same
sealed candidate. For a batch admitted for both simulation and synthesis:

```python
simulation = session.evaluate_candidate(
    candidate, call_id="check-sim", eda_scope=["rtl-simulation"],
)
synthesis = session.evaluate_candidate(
    candidate, call_id="check-syn", eda_scope=["synthesis"],
)
state = session.query_evaluation(candidate, call_id="check-sim")
if state["status"] == "completed":
    print(state["feedback"]["score"], state["feedback"]["text"])
```

- `call_id` is unique **within that Record**, not across all Workspaces. A new
  ID creates a new Run without changing candidate bytes. The same ID binds the
  same Scope, configuration selection, retention and publication options;
  changing those options on retry is rejected.
- The requested Scope must be a subset of the admitted batch Scope;
  implementation still requires synthesis in that Scope. This explicit-Scope
  API does not expand dependencies; the trusted caller can use
  `evaluation_scope` for expansion. Compatible retained synthesis can be reused
  within the same Record (see [Synthesis reuse](#synthesis-reuse-within-a-record)).
- Omitting `eda_scope` uses the batch Scope. Partial calls select only their
  stages from the batch's frozen EDA choices; they neither reload the
  configuration files nor change the full batch selection.
- If dispatch starts, the Run ID equals the call ID. Qualified failures before
  Run creation have `eda_run_id=null` and a `request_failure.call_id`. Calls use
  the `executions/.state/<call_id>/` controls for their small frozen invocation,
  recovery and publication receipts. No second result database or execution
  queue is created.

`query_evaluation` only reads verified public Feedback; it never launches,
recovers or republishes EDA. Pending calls have `feedback=None`, not score zero.
An EDA-terminal call without a public receipt is `finalizing`; retry the
evaluation explicitly to resume publication. Corrupt source or receipt
identities raise instead of returning a terminal result. Querying history does
not reopen the current Registry or EDA environment. Identical concurrent
evaluation calls are rejected while the original is active; query that call
instead.

Named calls do not overwrite the default result. `default` is reserved for the
full admitted batch Scope and is the call that group completion consumes.
Finished items reject new candidates and calls but permit queries and identical
admitted retries.

Named evaluation calls are trusted trainer APIs, not model-facing commands.
Bash self-checks during
[Agent editing](#agent-editing-one-container-and-one-record-per-interaction) do
not seal the Record, create formal Executions, invoke the formal Evaluator or
select a formal score; only native model completion triggers the final
evaluation.

### Candidate ancestry

Candidate ancestry is independent of model rounds:

- `parent_submission_id` may name any admitted, sealed candidate **in that
  Workspace**, even one that has never run EDA. The parent must have a valid
  sealed model receipt and unchanged bytes; a draft, another request's or
  item's candidate, or a nonexistent parent is rejected.
- `round_index` is a nonnegative trainer label, not a parent selector or a
  creation limit. Parents and children can share a label, labels need not be
  consecutive, and roots need not start at label zero.
- A generation slot is identified by `(item_index, group_id,
  generation_index)`, matching the Record rule. Different groups may reuse
  numeric labels; the same group slot cannot be reused by changing the round
  label.
- Workspace admission limits bound total work.

```python
# Both candidates can belong to the same model interaction.
base = session.submit_candidate(**base_completion)  # round_index=0; no EDA required
child = session.submit_candidate(**child_completion)  # parent_submission_id=base['submission_id']
session.evaluate_candidate(child, call_id="final-check")
item = session.finish_item(0, child["submission_id"], call_id="final-check")
```

### Final selection

`finish_item(item_index, terminal_submission_id, call_id="default")` selects an
explicit, publicly completed call covering the **entire admitted batch Scope**.
It may select an older candidate; it never chooses the latest or highest score
or runs EDA implicitly. Partial-Scope calls remain intermediate Feedback, not a
replacement for the Dataset's reward contract. All admitted drafts must be
sealed and accepted EDA calls settled before finalization; active or uncertain
submissions and incomplete publication require explicit recovery first.

The result and the Request item persist `selection: {record_id, call_id}`:

- The choice cannot change after its commit, even if the batch publication or
  acknowledgement is interrupted. Reopen reconstructs it from the original
  Records and call receipts; there is no separate selection/result database.
- Admission reads the committed Request item, not the final-result cache, so a
  lost acknowledgement cannot reopen the Workspace for new candidates or calls.
- `candidate_trajectories` retains all sealed candidates, including unselected
  and unmeasured ones.
- `rounds` reports the selected candidate's call plus available default
  evaluations on its ancestry, in Record order. Unmeasured ancestors are not
  assigned scores. Rows retain the original trainer `round_index` and include
  the actual ancestry `step_index` and `call_id`; repeated or skipped labels are
  valid. The trajectory remains the complete source of ancestry and other EDA
  calls.
- For the attachment helpers (`get_feedback_files` / `read_feedback_file`), the
  `round_index` argument selects a **position in the returned `rounds` list**;
  it need not equal that row's trainer label. Attachment verification compares
  the manifest with the selected row's actual label, Record and call identity.
- An inherited `/feedback/previous.yaml` uses the parent's completed default
  result when available; Gym does not guess which named call to expose instead.

### Synthesis reuse within a Record

For a later Implementation call on **the same sealed Record**, the scheduler can
bind an earlier completed Synthesis Execution instead of running synthesis
again. It uses the Run journal (`execution-reused`), not a second cache or a
copied Execution.

- Both the Run query and the trajectory expose `reused`; the Run query also
  names `source_eda_run_id` and separates `created_operations` from
  `reused_operations`.
- The original Execution and Feedback keep their Run ID, timestamps, hashes and
  retention policy. The new Implementation records the original producer in
  `consumes_artifacts`, and the new Scope aggregates that Synthesis Feedback
  with its own Implementation Feedback.
- The producer's finalized `artifacts.yaml` is a snapshot, not a live reverse
  index: later consumers are traced through their `consumes_artifacts` and Run
  events.
- High-level round summaries include `source_eda_run_id` for each Execution.
  When it differs from the round's `eda_run_id`, its `timing` describes the
  original tool run, not additional time spent on this call.

Reuse requires:

- matching resolved Configuration semantics, candidate/snapshot, verified tool
  and prepared environment, and hash-bound external worker/budget;
- no incoming control dependencies on the source or target Synthesis (custom
  gates are not bypassed);
- a fully finalized, successful producer with **all declared outputs retained
  and hash-verified**. Keep the netlist and required reports at the original
  call (for example `keep-netlist=true` and `keep-detailed-report=true`); later
  retention options do not retroactively keep or delete another Run's outputs.

Intentionally cleaned outputs cause a fresh synthesis. Missing or modified
outputs that are still declared retained are infrastructure faults, not silent
cache misses. There is no cross-Record reuse, even between byte-identical
parent and child candidates. A standalone Synthesis call always runs anew, and
arbitrary in-process worker callbacks conservatively do not reuse. Manually
created low-level Executions are always fresh; automatic reuse belongs to the
shared Scope scheduler used by both direct and durable execution.

### Workspace admission limits

Both `Gym.run` and external sessions accept `workspace_limits` with positive
`records` and `seconds` (defaults 256 and 86400). These bound new candidate
admission, not EDA CPU, memory, disk or action counts. Expiration does not
erase a submitted candidate, block its formal evaluation or prevent querying or
recovery.

```python
session = ExternalCompletionSession(
    gym=gym, batch=batch, adapter_id="external", model_identity={"name": "my-model"},
    workspace_limits={"records": 16, "seconds": 3600},
)
status = session.workspace_status(item_index=0)
# identity, deadline, limits, usage.records, expired, finished
```

Workspace metadata pins the original request, limits and admission deadline.
There is no active-Record cursor or Workspace action/output/EDA-call counter.
Each Record has its own editing lease: different candidates may be edited
concurrently, but two controllers cannot edit the same candidate concurrently.
Per-Record action receipts remain private and support retry deduplication and
trajectory reads. Trainer round labels do not determine parentage or impose a
shell lifecycle.

A new-candidate admission refusal is not an EDA verdict and does not invent a
zero reward. Previously completed results remain queryable. Command-model
execution observes the shorter of its model timeout and the remaining admitted
editing time, then force-seals even on failure. Formal EDA has its own
timeouts.

Remote final submission persists its accepted timestamp before closing the
editor. Recovery uses that timestamp, not the later worker start time, to
decide whether the model ended on time. Identical retries reconnect the same
submission. Published results remain `finalizing` until their worker releases
ownership. A connection timeout means unknown progress, not failure or
permission to create another candidate.

## Single-user remote direct submissions

For host preparation, restricted SSH access, service lifecycle and private
request transcripts, see the
[deployment handbook](../deployment.md). Its helpers wrap the
APIs below and add no other execution path.

- `RemoteGymClient` (`veriloggym/remote.py`) uses only the standard library and
  can be installed alone in a trainer container. It needs no Instance,
  Registry, YAML or EDA packages.
- The trusted EDA-side adapter is `scripts/integrations/remote/bridge.py`. It
  delegates sampling, admission, seal, EDA, recovery and publication to the
  Dataset, session and Runtime; it does not create another EDA scheduler or
  trajectory store.

### Deployment profile

The operator creates a private JSON deployment profile, for example:

```json
{
  "schema_version": 1,
  "socket": "/srv/silicongym/relay/bridge.sock",
  "workspaces_root": "workspaces",
  "datasets": {"training": {"path": "dataset.yaml"}},
  "jobs": 4,
  "tool_limits": {"slots": 4, "memory_bytes": 4294967296, "pids": 256},
  "max_pending": 16,
  "max_sessions": 128,
  "upload_bytes": 33554432,
  "gym": {"storage_limits": {"workspace_bytes": 107374182400, "entries": 1000000, "min_free_bytes": 10737418240}}
}
```

Relative paths in the profile resolve against the profile's directory;
references inside an EDA sidecar follow the usual Dataset/sidecar rules.
Dataset declarations can also contain `eda_config` and a `feedback_compositions`
map from Instance ID to composition file. These are trusted operator choices,
not model tool arguments. Composition contents are frozen in the external
session and use the normal publication and retention machinery (see
[Public multi-file Feedback](feedback-packages.md)). No waveform or log is
public unless explicitly selected. The indexed attachment reader serves
finalized selected-branch requests; it does not select a candidate from group
Feedback.

### Running the bridge and the client

Run the owner under the EDA manager's normal service or container lifecycle:

```bash
python3 scripts/integrations/remote/bridge.py serve --profile /srv/silicongym/profile.json
```

The socket's parent directory must be owned by the service user and accessible
only to that user. One bridge owns a Workspace root. No public TCP listener is
opened. The trainer's trusted adapter uses a fixed SSH command, not a generated
shell command:

```python
from veriloggym.remote import RemoteGymClient, RemoteWaitTimeout

client = RemoteGymClient((
    "ssh", "-T", "eda-host",
    "python3", "/srv/silicongym/SiliconGym/scripts/integrations/remote/bridge.py",
    "call", "--profile", "/srv/silicongym/profile.json",
))
inputs = client.open(open_id="rollout-001", dataset="training", split="train",
                     batch_size=4, seed=42, max_rounds=2, candidates_per_round=1)
request_id = inputs["request_id"]
# Model generation uses inputs['items'][i]['files']; no private Instance copy.
handle = client.submit(request_id, submission_id="candidate-001", item_index=0,
    round_index=0, generation_index=1, group_id="round-one", files=generated_files,
    prompt=model_prompt, response=model_response, model_started_at=None,
    model_finished_at=None, model_elapsed_seconds=None,
    sample_id="sample-001", generation_id="generation-001")
result = client.wait(handle, timeout_seconds=600)
# Next round: submit a new ID with round_index=1, parent_submission_id='candidate-001'.
# When work is settled, select this item's final candidate:
# item = client.finish(request_id, item_index=0, terminal_submission_id='react-001')
trajectory = client.trajectory(result["trajectory"], include_diff=True)
```

For selected-branch sessions, `client.finish` can be called as soon as work is
settled and a final candidate is chosen; it need not fill a round/candidate
grid. Its optional `call_id` defaults to `default` and is returned in the
persistent `selection`. Only group completion (`terminal_submission_id=None`)
requires the whole trainer grid and consumes default calls. Named evaluation
calls are available only through the trusted local Python API.

### Service budgets

- `jobs` bounds concurrent completion workers on the EDA service.
- `max_pending` and `upload_bytes` additionally bound pending snapshots.
- `max_sessions` is a cumulative cap on all `open` records admitted in this
  root, not a count of live sessions; nothing is garbage-collected
  automatically.

Choose budgets to suit the deployment. Completed input bodies are removed only
after the core completion result commits; Records, Feedback, upload hashes and
receipts remain.

Transport frames are at most 3 MiB for requests and 16 MiB for replies,
independent of candidate and export limits. Full uploads are hash-checked before
atomic publication. Public source trees or attachments larger than the frame
budget are not supported by this transport: it has no chunked or
content-addressed transfer and does not fall back to unbounded reads.

The private deployment profile may also set `workspace_limits` (see
[Workspace admission limits](#workspace-admission-limits)). They are frozen when
the external session is created and cannot be overridden by trainer `open` or
`begin-edit` calls. Reconnecting or moving to a child Record does not reset
them. `workspace_status` is a trusted local Python query; the remote client
does not expose it.

### Shared tool slots

Optional `tool_limits` limit live Agent editing containers and EDA runners
together, across this deployment's Workspaces:

- `slots` defaults to `jobs`. Memory and PID totals use each tool's declared
  resource limits, not sampled usage. A tool must declare and fit any
  configured memory/PID budget before it launches.
- Runner declarations come from the runner's resource policy; Agent
  declarations match the chosen sandbox limits.
- Without `tool_limits`, no shared admission is applied.
- This is admission control, not a replacement for Docker/cgroup hard
  enforcement.
- An optional absolute `directory` moves the slots out of this service's
  private root. Several relay endpoints (each with its own Workspace root) that
  declare the same `directory` and the same limits then draw from one shared
  set instead of fixed per-endpoint shares. A service that declares different
  limits for that directory is refused at its first admission.

The durable process monitor holds the reservation until its registered nested
tools are settled. Private `.requests/.remote/tool-slots/` files contain only
pointers to the original jobs and their charges; a bridge restart does not
reset them. After a lost monitor, its exact registered resources must be
cleaned before its reservation can be reused. A cleanup ownership mismatch
blocks new dispatch instead of assuming the old container stopped. Waiting is
cancellable and counts against the tool wall-time budget. Slots are not a task
queue and create no Record, Execution or EDA dispatcher.

### Postprocessing slots

Remote EDA postprocessing uses a separate host slot root with `finish_jobs`
slots per relay.

- The monitored Collector, Evaluator and aggregator jobs acquire this budget as
  leaves. Trusted host validation, redaction, Scope commit, public publication
  and retention use the same fixed-slot allocator inline.
- No parent holds a host slot while waiting for a child that uses the same
  root, and no additional worker or finalizer process is started.
- Runner limits and candidate simulation timeouts still apply, and the outer
  worker watchdog bounds the worker's whole lifetime. Necessary terminal
  publication and cleanup can continue after child cancellation.
- These host slots are trusted management CPU admission, not native process or
  container hard quotas.

This private budget is frozen in the call/owner or dispatch request;
reconnecting with the same identity cannot enable, disable or resize it. A local
adapter without an explicit `postprocess_admission` runs postprocessing
ungated. Queries do not acquire a slot or start postprocessing. Inline timing
appends `requested`/`admitted`/`finished` events to private
`host-phase-events.jsonl` files for that Execution or Scope, identifying
publication and retention separately. Missing diagnostics are not zero time
and do not replace durable phase receipts or cleanup evidence.

### Retries, recovery and results

- After a lost reply, repeat the **same open/submission ID with identical
  input**. Different content is rejected. Accepted work is not owned by SSH.
- A client or `wait` timeout is unknown progress, never a zero. Persist the
  returned handle and call `status(handle)`.
- After a service restart, accepted unfinished inputs are `paused`;
  `resume(handle)` explicitly reconnects the same session and EDA Run. Queries
  alone never dispatch EDA.
- Interrupted session *creation* without a complete external-session receipt
  requires operator inspection, not automatic Workspace reallocation.
- API and transport faults retain sanitized diagnostics and no reward.
  Qualified **terminal** failure zeros follow the consumption policy, and the
  public result retains that policy without private execution configuration.
- Remote `trajectory` returns a public identity/diff/EDA projection, not the
  raw host trajectory document.

An evaluator may also write `artifacts/score-components.json` in its Execution:
a flat JSON object of named, finite numeric reward parts next to its score (for
example per-component rewards that a trainer normalizes within a group).
Completed remote results, group `finish` results and request Feedback then
include `score_components: {operation: {name: value}}` for the completed
Executions of that EDA Run. The bridge only reads the file; it never computes,
changes or replaces the score, and results without the file are returned
unchanged.

### Security and host requirements

SSH authenticates a trusted, single-user controller, not a model. Protect its
credential and command launcher outside any untrusted Agent sandbox. The EDA
manager may control sibling tool containers through the host Docker socket;
neither the trainer nor an editing Agent receives that socket. This adapter
does not provide multi-tenant authorization, cross-host tool ownership recovery
or Docker-in-Docker.

For a dedicated trainer identity, force SSH to the fixed `call --profile ...`
entry and disable forwarding and TTYs. Keep its keys outside any Agent sandbox.
Native SSH `ControlMaster` with an owner-only `ControlPath` can reuse
connections for frequent queries; close the master explicitly when the run
ends. An SSH handshake failure is unknown progress, not a candidate zero or
permission to resubmit under a new ID.

The manager needs the normal Runtime dependencies, the pinned Docker provider
for interactive editing, a Docker client and the selected tool images. With a
host Docker daemon, bind sources must exist at the same absolute paths on the
host and in the manager. Transport the complete, unchanged Design Snapshot as
well as the selected Instance closure and Qualification evidence: copying only
one reference from a multi-file Snapshot fails its exact immutable-tree check.
The trainer and manager can run in separate containers or on two hosts linked
by the SSH relay; neither layout provides whole-host crash recovery. Agent
commands require their own separately qualified sandbox, not merely the outer
manager's container.

## Agent editing: one container and one Record per interaction

Direct and Agentic submissions share the same seal, candidate validation,
formal evaluator and Feedback publication. Direct submits files and does not
create an editing container. Agentic uses ordinary Bash in one container until
the trainer observes the model's native end event.

The model-facing tool list contains only `bash`. Task files supply public EDA
instructions and paths; there are no model-facing Gym commands and no finish
tool. Do not detect completion by searching generated text for an "end" token.
The trainer distinguishes normal termination, tool-call yields and abnormal
termination using its model framework, then calls the API below.

```python
public = client.open(...)
edit = client.begin_edit(
    public["request_id"], submission_id="candidate-001", item_index=0,
    round_index=0, generation_index=1, group_id="sample-group",
)
# begin_edit dispatches container preparation without waiting for readiness.
# Model generation can overlap it. Handles and IDs are adapter-owned.
result = client.bash(edit, action_id="tool-001", command=model_bash_command)
# Feed result back to the model; more ordinary Bash calls use the same edit.
# When the MODEL FRAMEWORK reports full completion, not a tool-call yield:
accepted = client.finish_round(edit, finish_id="completed", response=final_text)
feedback = client.wait(accepted)
```

`finish_round` is a trainer API, **not a model tool**. The optional `reason` is
`None` for a normal end, or `timed-out`, `nonzero-exit` or `resource-limit` for
an abnormal end. The adapter maps truncation and cancellation accordingly
instead of reporting a normal completion. The same finish ID and input are
idempotent; conflicting finishes are rejected.

The adapter uses its framework's structured completion state:

| Framework event | Adapter action |
| --- | --- |
| Tool-call yield | Call `bash`, return its result to the model; keep editing. |
| Normal final completion | Call `finish_round(reason=None)`. |
| Confirmed model/token budget exhausted | Call `finish_round(reason="resource-limit")`. |
| Confirmed model deadline expired | Call `finish_round(reason="timed-out")`. |
| Confirmed cancellation or model process failure | Call `finish_round(reason="nonzero-exit")`. |
| Connection lost; model outcome unknown | Query/reconnect using the existing handle; do not invent a completion or reward. |

An abnormal end preserves and seals the candidate, but skips formal EDA and
returns failure even when the files happen to contain a valid reference. A
later React round (a trainer-started follow-up round on a child Record) can
inherit those files and complete normally. This mapping belongs in the trainer
adapter, not in a model-facing prompt or token parser. Framework-specific token
budgets and stop reasons are not inferred from Bash exit codes.

Within one interaction, compilation, simulation and other public EDA tools are
ordinary Bash commands. Their output goes back to the model without sealing,
creating an Execution or assigning the formal reward. A nonzero command can be
followed by repairs. A command timeout or uncertain controller outcome ends the
round and stops its container rather than replaying arbitrary shell mutations.
For example, the model can write an RTL candidate, run `iverilog` and `vvp` on
a self-authored testbench, inspect the result, edit or add tests, and simulate
again in the same Record and container. Only its native final event ends
editing; there is no required self-test count or model-facing Gym completion
command. Available tools and the interaction's time and resource budgets still
bound this work.

The container has only Record-local public mounts: task files, declared source
copies, public previous Feedback, writable `/runfiles` and `/scratch`. No hidden
Instance, other Record, Docker socket, credentials, private receipts or control
directory is mounted. Each Bash call starts a fresh shell: files and
container-local temporary data persist, but shell variables and the working
directory do not. Build products belong in `/scratch`; candidate contracts
still apply to the complete `/runfiles` tree.

The durable monitor owns the container for its entire lifetime, including idle
time between model and tool calls. Accepting a finish stops all container
writers and verifies cleanup **before** waiting for a formal EDA worker, then
releases the editing slot. Seal/hash and formal evaluation use the normal
worker, so an EDA queue cannot prolong editing or turn its wait into a model
timeout. The whole candidate is sealed even if invalid; validation then
determines whether formal EDA can run. Formal scoring uses trusted
configuration and clean evaluation work, never Agent-generated reports.

A trainer-started React iteration creates a child Record via
`parent_submission_id`; it inherits candidate files and authorized default
previous Feedback. Multiple candidate Records in the same Workspace can be
edited in parallel.

### Limits and ownership

```json
{
  "jobs": 4,
  "agent_jobs": 2,
  "agent_policy": {"commands": true, "seconds": 600, "command_seconds": 300},
  "agent_sandbox": {"provider": "docker", "image": "sha256:<64-hex-image-id>"}
}
```

These are fields in the operator's deployment profile, not a separate
environment registry. `jobs` bounds completion workers; `agent_jobs` bounds live
editing rounds (defaults to `jobs`). When full, admission refuses a new round
before creating its Record; retry the same submission later. Completed results
and existing edits remain accessible. The optional `tool_limits` additionally
shares declared memory/PID/slot admission between whole editing containers and
EDA jobs, including the editor's idle time. It is not a hard machine-wide
budget covering unrelated processes or idle EDA pools.

Agent policy defaults: commands disabled, 600 seconds per round, 300 seconds per
command, 256 KiB per command input and 256 KiB per returned result. The reply
budget includes serialization overhead. There is no cumulative Workspace
action/output quota. A single absolute editing deadline also bounds commands;
model inference and token budgets remain the trainer's responsibility.

Docker provides a nonroot, read-only-root, no-network, no-capabilities boundary
and memory/PID limits. The image needs Bash, `sleep`, `mkdir`, `prlimit` and
the public tools required by the task. Defaults are 1 GiB RAM without swap, 64
PIDs, 2 CPU equivalents and 64 MiB tmpfs. Candidate file/count/storage guards
are soft periodic checks, not filesystem hard quotas. Each `docker exec` Bash
call reapplies the per-process limits, including address space, file size,
open files and disabled core dumps. These limits do not propagate from the
container's main process to later exec calls; the Docker client itself does not
receive the candidate address-space limit.

Only trusted host code controls Docker. The output collector drains bounded
stdout/stderr outside the sandbox, with no action-log mount. Setup diagnostics
stay private. Action intent is saved before dispatch, followed by the bounded
result and timestamps. Retrying the same action returns that result; uncertain
actions are not redispatched. The final trajectory exposes command order and
outcomes, not private controller paths.

After a bridge restart, the round can reconnect to a container that is still
owned and live. This is not shell checkpoint restoration: a lost container is
not silently recreated to continue the same Record. The monitor/cleanup boundary
and final-submit receipts remain authoritative. A client disconnect does not
itself end the round; the persistent deadline still applies. Use `edit_status`
to find an auto-finalized completion and `status`/`resume` for an accepted
final submit.

## Terminal failures in qualified setups

For a confirmed terminal infrastructure/dependency zero, the host attaches
`failure_policy`. When the current definition, frozen configuration/environment
chain and dispatch match a passing reference Qualification, the rule is
`qualified-failure-zero` and `training_classification` is
`model_output_noncompliant`. Keep the candidate's zero in its training group;
proof that the candidate caused the physical fault is not required. The original
`failure_kind`, logs and diagnostic facts remain unchanged. A missing coverage
measurement is still missing, not a measured zero.

When that matching proof is unavailable, the host emits
`rule=unverified-failure`, `qualification=null`,
`qualification_pass_issued=false`, `unverified=true` and
`training_classification=null`. The default trainer policy is warning-only: an
identity-bound, confirmed terminal infrastructure/dependency zero is consumed
as a numeric zero while retaining the warning, binding hash and raw reason; it
never becomes a Qualification or a model-output classification. Set
`VERILOGGYM_STRICT_QUALIFICATION=1` to reject such unverified terminal zeros
instead. Request/transport faults, identity mismatches, nonterminal results and
ambiguous replies are rejected in either mode.

If validation itself raises, or an Execution directory cannot be created after
the Run has been frozen, a round can contain `startup_failure` and fewer (even
zero) `executions`. It still returns a numeric zero and a reason, and the next
React round can proceed. Only separately verified current environment
identities and a matching reference authorize `model_output_noncompliant`;
warning-only consumption does not issue that classification. Missing tools,
unfrozen requests and uncertain running jobs are not assumed qualified. See
[pre-dispatch failures](executions.md#failure-before-any-eda-dispatch).

If Synthesis fails and Implementation never starts, the host verifies the
frozen dependency gates, run identities and hash-bound upstream/downstream
Feedback. The skipped node's **declared** environment must match that same
whole-chain reference. The absence of an observed environment for it is not a
failed environment check: no environment resolution, tool stages or
measurements are fabricated. `failure_policy.reason` names these undispatched
nodes. An `after` edge alone cannot justify skipping its consumer when the
upstream fails.

Unverified configurations, changed evidence, missing upstream environment
verification and nonterminal or ambiguous transport results do not receive
Qualification authorization. In warning-only mode they may still produce the
explicit `unverified-failure` terminal zero described above. Querying stored
results never rewrites them.

## Request faults are not terminal rewards

Failures before an EDA Run exists, or while waiting for or importing a reply,
are also recorded. `gym.get_request(request_id)["faults"]` reads their safe
summaries: request/item/submission identity, input fingerprint where available,
phase, time, exception type and errno. The small immutable JSON files live
under `.requests/<request-id>/faults/`; original messages and bounded
tracebacks are private `.requests/<request-id>/.state/faults/` files. Reading
does not consult the current Registry, rerun EDA or expose those private texts.

These observations have **no score**, and `training_consumable=false`:

- `not-started`: this fresh call failed before dispatch; this does not prove
  that the selected current configuration/environment was verified.
- `unknown`: EDA might still be running, or its final result cannot be safely
  read or published. A timeout is not evidence of EDA termination.

A facade item that fails early still shows `score=0` for display, with an
`error.request_fault` receipt. This is not a qualified training reward;
`consume_feedback` rejects it. After possible dispatch, a facade exception
raises `GymError` with `request_id` instead of producing a completed zero
batch. Other completed items and existing EDA/Record results remain in their
original locations. `request.status=failed` describes the **facade call**, not
the state of a detached EDA owner.

```python
try:
    run = gym.run(batch=batch, model=model)
except GymError as exc:
    print(exc.request_id, exc.gym_fault)  # small persistence/status receipt
    if exc.request_id is not None:
        state = gym.get_request(exc.request_id)
        print(state["faults"])
```

If fault storage itself fails (for example ENOSPC), `exc.gym_fault` explicitly
reports `persisted=false` and the safe persistence error. No reward or
successful durability claim is fabricated. If even the initial `request.yaml`
could not be saved, `get_request` cannot reconstruct a full request: keep the
exception receipt and repair storage first. A committed batch Feedback is never
replaced by a later reporting failure.

External completion failures retain their input reservation and original
request/submission identity; reconnect with identical inputs. Uncertain
reservation publication requires closing and reopening the session to read
durable facts first. This does not recover an optimizer. Unbound requests do
not inherit an earlier Instance PASS. A trainer-side queue must keep the
original input identity when reconnecting. Transport failures are not Scope
Feedback; an explicit host error still requires trusted host-side diagnosis and
recovery.

## Qualified failure before an EDA Run is created

There is one narrow terminal path for an already submitted, **sealed**
candidate:

- The synchronous dispatch using default adapters must have raised, and the
  Record lock must confirm that no Run, partial reservation, owner or Execution
  exists **for that call**. Other calls on the candidate remain independent.
- Before dispatch, Runtime saves a small configuration/adapter/deployment
  identity in `Record/executions/.state/<call_id>/request-admission.json`.
- Only on failure does it verify the selected Tool/Source/Prepared environments
  and match **one** current passing reference Qualification for the entire
  selected scope. Normal dispatch adds no environment probe or reference
  re-execution for this policy.

If these checks and durable publication succeed, the original diagnostic stays
in the request journal and
`Record/executions/.state/<call_id>/request-result.json` records the qualified
terminal zero. Public results contain:

- `score=0`, `failure_kind=infrastructure_error`, and a safe reason in `text`;
- `failure_policy.training_classification=model_output_noncompliant`;
- `request_failure`, binding request, Workspace, Record, call ID, candidate
  hash and the immutable result's hash;
- `eda_run_id=null` and **no Executions or measurements**. A null ID is not a
  null reward or a fabricated Run.

External trainer adapters can consume this receipt through the shared policy.
Candidate groups keep the member, and a React round can create a child of it.
Public score/text, the optional diff, the history reader and the trajectory
(`record["request_results"]`, one entry per failed call) expose the saved
outcome. Reconnecting an identical completion reads it without EDA or a new
environment/Qualification check, including after an interrupted reply
publication.

This path is limited to default configurations, dependencies and executable
adapters with default outer watchdogs and plain score/text Feedback. Custom
configuration/dispatch and multi-file Feedback compositions are not
automatically authorized. Missing or unsealed candidates, failed identity or
environment checks, missing matching proof, active or partial Runs, and failed
result persistence still raise with request diagnostics; no consumable zero is
invented. The underlying `request_fault` observation itself remains
non-consumable even when a separate, fully bound terminal receipt was
established later.

## Reusable per-Instance EDA choices

Keep split membership in `dataset.yaml` and optional execution choices in a
separate sibling `eda-config.yaml`. Load the choices once:

```python
dataset = VerilogGymDataset(
    "data/datasets/opentitan-training-rtl-simulation/dataset.yaml",
    eda_config="eda-config.yaml",
)
feedback = dataset(model, split="test", batch_size=1, seed=42, max_rounds=2)
```

The sidecar contains a partial mapping, not another Dataset:

```yaml
schema_version: 1
instances:
  opentitan--subdesigns--ascon--tasks--rtl--instances--iclad26-ascon-pkg-generation:
    rtl-simulation:
      file: configs/ascon-verilator.yaml
```

`file` points to a trusted custom Configuration YAML (a complete configuration
or an explicitly pinned inherited configuration). Give a custom file its own
`configuration_id`, distinct from the IDs registered by that Instance. For
example, copy the Instance's simulation Configuration, change its ID, and set
`retention.keep-compile-log: false`. Naming a file in this table does not
create its contents or install an EDA tool.

To select a registered Configuration instead, replace the `file` entry with
`registered: <configuration-id>`. For the physical-scope ASCON reference
Instance, an available selection is
`implementation: {registered: openroad-orfs-asap7-200ps-u40}`. Do not put both
`file` and `registered` in the same stage entry.

- Relative `eda_config` paths start at the **Dataset YAML's directory**;
  relative `file` paths start at the **sidecar's directory**, not the process
  working directory.
- A table may cover Train, Test and Validation together. Sampling keeps only
  the current items' selections; no caller-side filtering is needed.
- An omitted Instance or stage uses its Instance default. No sidecar is loaded
  implicitly: without `eda_config`, Instance defaults apply.
- Unknown or outside-Dataset Instance IDs, duplicate YAML keys, missing custom
  files, and stages outside the Dataset's fixed EDA Scope are rejected at load.
  Registered IDs, compatibility and effective dependencies are checked before
  invoking the model or accepting external completions.
- File contents and inherited sources are frozen when the Dataset is
  constructed. To use edited files, construct a new Dataset. Selected snapshots
  survive batch serialization and are recorded with the request and each EDA
  Run; they are not included in model input or public HF metadata.
- This works for the convenience call, `sample()` → `Gym.run()`, and
  `ExternalCompletionSession`. Split membership, Dataset hash and sampling
  `batch_id` are unaffected; each actual call still gets a new `request_id`.
- Direct call overrides (below) take precedence **per Instance/stage** over the
  table; the table takes precedence over Instance defaults. Overrides are
  best-effort and do not inherit the defaults' Qualification guarantee.

## Per-call advanced overrides

Advanced callers can override one batch item's EDA Configuration without
changing the resolved Dataset. The outer key is always an Instance ID, because
one batch may contain heterogeneous Instances:

```python
# This batch's Dataset Scope contains rtl-simulation.
run = Gym().run(
    model=model,
    batch=batch,
    custom_configurations={
        "opentitan--subdesigns--ascon--tasks--rtl--instances--iclad26": {
            "rtl-simulation": "/experiment/configurations/ascon-verilator.yaml",
        },
    },
)
```

For a different Dataset whose Scope includes Synthesis and Implementation, the
same per-Instance shape selects a registered operating point:

```python
run = Gym().run(
    model=model,
    batch=physical_batch,
    registered_configurations={
        "opentitan--subdesigns--ascon--tasks--rtl--instances--iclad26": {
            "implementation": "openroad-orfs-asap7-200ps-u40",
        },
    },
)
```

Selections must belong to the Dataset's fixed EDA Scope. A caller may use a
registered selection or a custom file for one Operation, never both. Custom
files are trusted trainer inputs, not Agent-editable files. Direct call
arguments are frozen once for the synchronous run (sidecar contents are already
frozen when the Dataset is loaded), and the Runtime snapshots the canonical
YAML into every Record before creating Executions. Only qualified defaults
carry the project's availability guarantee; custom Configurations are
unqualified, best-effort experiments.

## Facade rollouts

### Sampling

Sampling ranks one split deterministically from the Dataset byte hash, seed and
Instance ID. `batch_index` selects the next non-overlapping page; the final page
may be smaller than `batch_size`. Sampling never silently wraps or switches to
replacement.

### Sandbox

The facade creates one Workspace per batch item and one child Record per
interaction round. The model command runs inside a bubblewrap filesystem
namespace containing only:

```text
/runfiles   read-write candidate
/scratch    read-write temporary files, separate from candidate
/task       read-only agent-files
/feedback   read-only sanitized prior-round Feedback
/source/... read-only Record-local copies of explicitly published source ranges
```

The default local adapter requires Linux `bubblewrap` (`bwrap`) with
unprivileged user namespaces enabled. A trusted deployment can instead select
`DockerAgentExecutor` with a prepared immutable image and the same public view.

The command receives sanitized `VG_*` identity variables. Through the
filesystem namespace it cannot see the repository, hidden oracle, other
Workspaces or other Records. The Workspace edit lock is held from model launch
through unconditional Record sealing. Candidate validation is separate: an
illegal edit is still sealed and returns score 0 without invoking the EDA
runner.

`CommandModelAdapter` runs a model command inside this sandbox. The command
must be available in the sandbox's `/usr` runtime and communicate through the
mounted files and `VG_*` variables. This adapter does not provide in-process
model callbacks, GPU/runtime mounts, network policy, streaming batches or
model-output retention.

### Dispatch and concurrency

Each Instance is dispatched through its resolved Dataset EDA Scope, default
EvaluationPlan, default Configurations and deployment. Ordinary callers do not
select a runner, image or EDA tool.

| Parameter | Meaning | Default |
|---|---|---|
| `batch_size` | Requested Instance count; the last page may contain fewer | Explicit at sampling |
| `jobs` | Concurrent batch item rollouts; effective limit is `min(jobs, actual_item_count)` | Actual item count |
| `operation_jobs` | Dependency-ready Operations within each Record | Operation count in the scope |

For `batch_size=8, jobs=4`, at most four items advance concurrently, not 32.
For a final page containing two items and `jobs=8`, only two items can run.
Each item advances to its own next round as soon as its previous round
finishes; there is no round-by-round barrier across items. The call waits for
the whole batch and returns items ordered by `item_index`, even when completion
order differs. Operation dependencies (such as Synthesis before
Implementation) still apply. These limits do not cap EDA-internal `make -j` or
GPU usage; deployment resource budgeting is a separate concern.

Qualifying real EDA through the facade requires the Design pack's reference and
fault fixtures and a matching Instance-specific suite, which are not part of
the source repository. A Qualification establishes environment behavior, not
model capability. Keep generated build and work files on a Linux filesystem
when using tools that generate many small files, such as Verilator.

### Item results and trajectories

An empty sealed candidate is a valid checkpoint, even though it fails the Task
contract; a later round can inherit it and create the missing files. Missing,
truncated or hash-inconsistent manifests are still rejected. An item-level
exception returns score 0 with `error.failure_kind: infrastructure_error`, the
phase/reason and any completed rounds; other items continue to the batch
barrier. If no Workspace was created, `work_id` and `trajectory` are null and
`rounds` is empty. Invalid Dataset/global arguments remain preflight
exceptions.

`run.trajectories` follows batch order; the convenience call returns the same
handle at `feedback['items'][i]['trajectory']`. A handle identifies one terminal
Record and its parent chain, including a partially prepared final Record on
failure. The view includes Record identity, model results, all EDA Runs and
Execution/Scope Feedback; `include_diff=True` reads the stored diff on demand.
A fork's sibling Records are not included. Workspace-level rollout control is
labelled separately (`rollout_applies_to_terminal`); it is not the branch's own
termination event. Missing model metadata is reported as null.

`load_trajectory` needs neither EDA nor bubblewrap nor current Instance
admission. It checks stored identities, candidate manifests and referenced
Feedback hashes, and reports broken references rather than skipping a round. It
never launches work or repairs files. Handles are locators within a trusted
Workspace store, not exports or access tokens; the store must still exist. This
inspection API is for the trainer and Runtime, not an additional mount or
privilege for the Agent.

Minimal model metadata is saved atomically at Record `.state/model-run.yaml` at
launch, process exit and seal completion. It includes round/adapter identity,
exit/timeout/launch-failure and candidate hash, but no prompt, command, stdout,
token IDs or logprobs. Workspace `.state/rollout.yaml` holds only interaction
control and the observed stop reason; `.state/item-failure.yaml` records item
errors. `running` is the last observed state, not a liveness guarantee. The
facade does not restart or recover an interrupted model loop; see
[Detached EDA execution and recovery](#detached-eda-execution-and-recovery) for
what EDA recovery covers.

## Call identity and read-only status

An admitted `Gym.run` call gets a new `request_id`, even when its deterministic
`batch_id` matches an earlier call. The ID is returned by `run.request_id`,
`feedback['request_id']` and each `feedback['items'][i]['request_id']`. It also
reaches the trusted `ModelContext`, sandbox `VG_REQUEST_ID`, persisted model
context and Workspace rollout. It is not a model-service request ID, candidate
generation group, remote job ID or idempotency key.

Before dispatching any item, the runtime atomically stores a small control
journal at `<workspaces_root>/.requests/<request_id>/request.yaml`. It holds the
sample identity, limits, observed call/item state and trajectory handles, not
copied candidates or another set of Execution logs. Completed batch Feedback is
published as `feedback.yaml`, with its hash bound by the journal. Both files are
Runtime-only and are never mounted to an Agent.

```python
# Uses the same Workspace store as the original call; no live Registry or EDA.
state = load_request(request_id, workspaces_root=store)
feedback = state["feedback"]  # null until terminal batch Feedback is published
for item in state["items"]:
    print(item["item_index"], item["status"], item["trajectory"], item["error"])
```

- Queries never launch or retry work. Repeating `Gym.run` creates a new request
  and new Workspaces/Records, not a reconnect.
- A request's `completed` means the batch returned terminal results, not that
  all candidates passed.
- Item-level infrastructure failures remain score 0 and do not erase other
  results; they are durable even when the failed item has no Workspace.
- A failure of the dispatcher itself raises `GymError` carrying `.request_id`
  and records the failed call. Invalid Dataset/global configuration arguments
  are rejected before admission, with no request.
- If the process is killed, `running` remains the last observation; the
  request journal has no automatic recovery or liveness detection. Do not
  manually resubmit assuming exactly-once remote execution.

`timing` consistently carries `created_at`, `started_at`, `finished_at` and
`elapsed_seconds`; item timing additionally includes `queue_seconds`.

| Projection | Measurement boundary |
|---|---|
| Request | After preflight/config freeze, before dispatch, through collection of terminal item results; excludes final Feedback publication |
| Item | Worker entry through all rounds or caught failure; queue is admission to worker entry |
| Round | Record creation, model start, Scope Feedback creation; elapsed remains null |
| Round `model_timing` | Managed command start/exit; monotonic duration excludes sealing and EDA |
| Execution | Execution creation/start/finish; exact elapsed remains null |

Request, item and command durations use the local monotonic clock, not
subtraction of wall clocks. Timestamps project recorded facts (including
runtime clock-order clamping); they are not precision latency measurements. No
remote transfer, EDA-only CPU time, GPU inference time or model-service timing
is inferred. A scripted command's duration is not an LLM inference benchmark.
Unknown or not-yet-observed times remain null. The top-level
`feedback.created_at` is the Feedback creation time, not request admission.

Each round also projects the Record's `generation_group_id` and
`generation_index`; ordinary linear rounds keep both null. No batch or group is
invented to fill these fields. Feedback and model metadata without these fields
remain valid, and Records are never rewritten. Querying a call verifies its
stored Feedback hash and identities; use `load_trajectory` for the candidate,
Execution and Feedback integrity checks of its referenced Records.

## Optional Agent text-feedback history

Enable this local feature on the facade or `Gym.run`:

```python
feedback = dataset(
    model, split="train", batch_size=2, seed=42, max_rounds=3, stop_score=None,
    feedback_options={"include_history": True, "include_candidate_diff": True},
)
```

`include_history` is Boolean and defaults to false; `/feedback/previous.yaml`
is unaffected. Enabled Agents receive
`VG_FEEDBACK_HISTORY_INDEX=/feedback/history.json` and
`VG_FEEDBACK_TOOL=/tools/feedback.py`. The standard-library-only reader offers:

```bash
python3 /tools/feedback.py list
python3 /tools/feedback.py read FEEDBACK_ID_FROM_LIST
```

Or inside the Agent Python process:

```python
import sys
sys.path.insert(0, "/tools")
from feedback import FeedbackClient

client = FeedbackClient()
listing = client.list_feedback()
if listing["status"] == "ok":
    for entry in listing["items"]:
        result = client.read_feedback(entry["feedback_id"])
        if result["status"] == "ok":
            print(result["feedback"]["score"], result["feedback"]["text"])
```

The same class is exported as `veriloggym.FeedbackClient` for trusted host code
working with an already granted view. It is **not** a host authorization
service. The Agent CLI accepts IDs only, never host paths. A raw stored Record
directory is not the mounted view: its history mountpoint is deliberately empty
outside the Agent namespace. Host inspection uses `load_trajectory`, which must
not be given to an untrusted Agent.

Lists are oldest-first and contain IDs, record/run/round identity, availability
and a reason. Reads return the full published score/text plus identity and
creation time. Diff is the text already selected by `include_candidate_diff`;
the reader does not recompute or append it. Only completed, explicitly granted
ancestors of the same request, batch item and Workspace are eligible. A current
draft has no EDA Feedback yet, so the first round lists zero entries.
Final-round Feedback still comes through the ordinary facade. This is not an
in-model EDA-call API.

Each completed round publishes one minimal projection in its own
`feedback/public/<feedback-id>.json`. Scope Feedback and the append-only EDA
event log remain authoritative. Each invocation freezes a small
`feedback/history.json` grant, anchored by path and hash in
`.state/model-run.yaml`; the grant also pins the reader code. Before launch,
Runtime rechecks the parent chain, model owner, source and publication
identities and hashes. Only individual public files are bind-mounted onto a
private read-only `/feedback/history` overlay. No ancestor directory, raw Scope
metadata, Evidence, oracle or EDA log is mounted. Earlier bodies are not copied
into descendants, and no second trajectory database is introduced.

IDs and handles are not access credentials:

- Unknown, sibling and foreign IDs all return `denied/not-authorized`, without
  an existence oracle.
- Missing authorized content returns `unavailable`; changed hashes, symlinks
  and invalid content return `corrupt`.
- These query failures carry **no fabricated score** and never change prior
  rewards.
- CLI exit codes: 0 (successful query), 3 (denied), 4 (unavailable),
  5 (corrupt) and 2 (argument error). Lists may succeed while individual
  entries are unavailable.
- A changed mount grant fails closed before Agent launch rather than expanding
  access.

This keeps the trusted Task/evaluator text boundary; it does not semantically
detect secrets mistakenly placed in public Feedback. Host code and
administrators remain trusted; this is not protection against a malicious host
racing its own mounts. Small publications and grants stay with Records and are
not removed by Execution build and temporary-file cleanup. Feedback history has
no TTL, remote transport, waveforms, attachments, cross-request grants or
training adapter.

Local multi-round qualification should verify that each candidate receives
only the authorized ancestor Feedback. Such fixture runs establish the history
interface's behavior; they do not establish model performance or Training
admission.

## Optional local Hugging Face data view

The bridge imports definition and file helpers directly, without loading the
execution Runtime. Each export reads the source Dataset once and uses those
same bytes for hash verification, document comparison and the exported YAML.

Install the `hf` extra (`python3 -m pip install -e ".[hf]"`) to use this
bridge. Ordinary `VerilogGymDataset`, sampling and Gym usage do not import or
require the HF `datasets` library. This is a data interface, not a Trainer
adapter, and it never uploads to the Hub.

```python
from veriloggym import VerilogGymDataset

dataset = VerilogGymDataset(
    "data/datasets/codev-r1-starter/dataset.yaml"
)
view = dataset.to_hf()                # datasets.DatasetDict, one row per Instance
row = view["train"][0]               # no Workspace, Record or EDA side effect
print(row["id"], row["problem_statement"])
dataset.validate_hf(view.shuffle(seed=42))

bundle = dataset.export_hf("workspaces/my-new-hf-export")  # must not exist
restored = VerilogGymDataset.from_hf(bundle)
assert restored.sha256 == dataset.sha256
batch = restored.sample(split="train", batch_size=1, seed=42)
# Only an explicit Gym.run(model=..., batch=batch) starts the normal lifecycle.
```

The equivalent local file commands are:

```bash
python3 scripts/hf_dataset.py export \
  data/datasets/codev-r1-starter/dataset.yaml \
  --output workspaces/my-new-hf-export
python3 scripts/hf_dataset.py validate workspaces/my-new-hf-export
```

The bundle contains the **unchanged original bytes** of `dataset.yaml`, one
`<split>.parquet` file per resolved split (`train`, `test`, `validation`), and
a `manifest.json` with file hashes and row counts. Split policy, scope, seed,
selection metadata, Dataset hash and deterministic sampling are therefore
unchanged. The manifest is published last, so an interrupted export is not
importable. Existing destinations are never overwritten. The manifest contains
no absolute source paths or cache locations, so the bundle can move as a unit.

The public `task-metadata` profile contains `id`, `definition_sha256`, `types`,
Design/Subdesign/Task, an optional `problem_statement`, public file descriptors
(`id/path/sha256/size_bytes`) and candidate descriptors
(`path/role/required`).

- Only Instance-declared `agent-files/` files are eligible. Of these, only the
  declared `task-statement` is inlined, when it is UTF-8 `.md`/`.txt` and at
  most 1 MiB; other files are described, not copied.
- The exporter does not follow the Agent source allowlist or include baseline
  RTL, candidate contents, hidden tests/oracle, Configuration, Record logs or
  the definition dependency closure.
- This relies on trusted Instance authors to declare a genuinely public task
  statement; it is not semantic leakage detection.

Standard HF tools can load these local files independently:

```python
from datasets import load_dataset

view = load_dataset("parquet", data_files={
    "train": str(bundle / "train.parquet"),
    "validation": str(bundle / "validation.parquet"),
})  # list every split the bundle has; HF may create its own data cache
restored.validate_hf(view)
```

`validate_hf` checks the **entire** resolved Dataset. Row reordering is
allowed; missing, duplicate, wrong-split, unknown, stale or altered rows are
rejected. `from_hf` additionally checks the local bundle's hashes and fixed
primitive Parquet schema. Both recheck the selected Instance definition
closures and current Qualification; a qualification-only corpus cannot bypass
admission by changing its usage to training. Readable data alone does not
install EDA or provide executable definitions: the receiving Gym still needs
its local Registry and environments. Pass `expected_manifest_sha256=...` (or
the matching CLI option) when a separately trusted digest is available;
self-contained hashes detect corruption but are not a signature or proof of the
intended original corpus.

The bridge does not turn arbitrary HF-selected rows into Gym batches or use HF
shuffle order as Gym sampling order; rebuild and validate a resolved YAML to
change membership. HF streaming, remote revisions, Hub publishing, portable
source installation and Trainer/Transformers/TRL integration are not provided.
Indexing, local loading and ordinary data transforms have no built-in Gym
callback; caller-supplied `map` functions are the caller's own code.
