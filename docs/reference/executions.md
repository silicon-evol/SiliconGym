# EDA Runs and Executions

This page describes how SiliconGym evaluates a sealed Record: the EDA Run
lifecycle, per-Operation Executions, durable recovery, resource budgets,
environment resolution and Scope scheduling. Commands run from the repository
root. Most callers use the [Python facade](public-api.md) and never call these
scripts directly.

## EDA Run control lifecycle

`scripts/manage_eda_run.sh` exposes the low-level lifecycle primitives. The
Dataset facade does not expose them, and ordinary model trainers do not need
them.

Prepare one complete logical request:

```bash
scripts/manage_eda_run.sh prepare-eda-run \
  "$WORK_ID" "$RECORD_ID" \
  --scope rtl-simulation,synthesis
```

This persists the following boundaries, in order:

```text
executions/plans/<eda-run-id>.yaml
→ executions/keep-policies/<eda-run-id>.yaml
→ executions/runs.tsv: requested
→ executions/runs.tsv: started
→ Execution directory + execution-created event, once per Operation
```

For crash-boundary and recovery testing, each step can also be called on its
own:

```bash
EDA_RUN_ID="$(scripts/manage_eda_run.sh request-eda-run \
  "$WORK_ID" "$RECORD_ID" --scope rtl-simulation,synthesis)"

scripts/manage_eda_run.sh start-eda-run \
  "$WORK_ID" "$RECORD_ID" "$EDA_RUN_ID"

scripts/manage_eda_run.sh create-execution \
  "$WORK_ID" "$RECORD_ID" "$EDA_RUN_ID" rtl-simulation

scripts/manage_eda_run.sh query-eda-run \
  "$WORK_ID" "$RECORD_ID" "$EDA_RUN_ID"
```

The query reports expected, created, missing, queued, running and terminal
Operations, dependency blockers, the frozen DAG identity and orphan Execution
directories. A process interrupted after materializing only part of the plan
therefore remains auditable.

`executions/runs.tsv` is append-only and validated before every append. Each
EDA Run follows:

```text
requested -> started -> execution-created* -> execution-terminal*
          -> completed | failed | cancelled
```

`completed` requires a persisted Scope Feedback file. Normally every expected
Execution must exist and be terminal. The explicit pre-dispatch
`startup_failure` path can complete with fewer (or no) Execution directories:
those actually created must be terminal, and missing ones stay
`not-dispatched`, never ready. `failed` means an infrastructure failure
prevented authoritative Scope Feedback.

### Failure before any EDA dispatch

After a Run's Plan and dispatch are frozen, a synchronous exception in
candidate validation or Execution creation is recorded in the Runtime-only
`executions/.state/<eda-run-id>/startup-failure.json`. It preserves the phase,
exception/errno, private cause, frozen identities and environment verification
result. Scope Feedback copies a safe explanation and a hash-bound summary; no
Operation, environment resolution or measurement is fabricated. Any
already-created empty directories receive pre-start infrastructure failure
Feedback with `started_at=null`. Missing directories are not invented to fill
out the Scope.

Environment preflight runs on this failure path only, without copying source or
running candidate RTL or the reference. A matching whole-chain reference
Qualification plus successful current environment checks permit the normal
qualified zero training policy. Unknown or mismatched environments do not
receive that proof.

A per-Run `scheduler.lock` serializes dispatch and this terminalization. Live,
previously dispatched or ambiguous orphan Executions cannot be reclassified as
startup failures. A persisted startup failure or Scope commit is resumed
without retrying candidate validation, directory creation or EDA. Failures
before a frozen Run exists, or failure to persist the receipt, are never turned
into completed Scope results; a missing transport reply is not startup
evidence.

### Trusted host process initialization

The local Runtime preloads its own orchestration modules and schema caches in a
single-threaded template process, then forks independent Scope owners and
process monitors from it. A monitor may also fork the built-in checkpointed
Operation worker. Task runners, Collectors, evaluators and custom workers still
execute as separate commands; neither candidate code nor the caller's training
entry point is imported into the template.

The fork readiness reply carries the child's boot ID and start ticks, captured
before the child runs, so a short job that finishes before the launcher
receives the reply is not mistaken for a startup failure.

The template affects process startup only, not execution semantics. Per-Run and
per-Execution locks, write-ahead dispatch intents, cancellation, output hashes
and recovery receipts stay under their `.state` directories. Losing the
template does not kill its detached children or authorize another EDA
invocation. Nested phase submission uses an inherited event notification to
wake the existing monitor; the persisted registration remains authoritative if
the notification is lost.

The private `/tmp/vg-host-<uid>-<identity>/` directory is an ephemeral launch
cache, not a second job queue. Templates are separated by source/interpreter
identity and by host cgroup, CPU affinity, resource limits and umask. They exit
after 60 seconds without launch requests. Changes to preloaded source require a
new Runtime; a live template rejects changed source rather than mixing
versions.

### Runner input preparation

Before a runner starts, `runner_context.prepare` reads one hash-checked
Environment resolution. Its Execution ID, provider, tool/prepared identities and
Design snapshot must match the frozen Configuration and dispatch; container
workers also require the same immutable image ID. Invalid input fails before
initial Evidence is published or any runner starts.

This step owns source bindings, the candidate map, the initial Evidence planes,
runner directories and parameter projection. JSON preserves complete parameter
values; scalar environment variables and fixed dimensions are derived in the
same pass. Parameter names that normalize to the same variable are rejected
instead of silently overwriting each other.

`.state/worker-initialized.json` is published after these files and binds both
the Configuration and Environment resolution hashes. Before that checkpoint,
interrupted setup can be rebuilt because no phase has started. After it,
re-entry checks the frozen source bindings and candidate map and leaves runner,
Collector and evaluator output unchanged. A changed input is an error, not an
instruction to regenerate it.

The Execution-local path contract (including `VG_RECORD_DIR`) is shared by all
data packs. Data-pack-specific mappings belong to the pack's own runner: for
example, the ASCON runner reads `VG_PARAMETER_RUN_PROFILE`,
`VG_CONTAINER_IMAGE_ID` and `VG_PREPARED_EXPORTS_JSON` itself. Closure table
headers and extra build, netlist and report retention switches are likewise
runner-owned. The core provisionally keeps the Configuration's declared
retention keys; package runners must preserve any additional output the
Collector needs until Feedback is published. Actual retention is decided after
the Scope completes.

## Execution lifecycle

Each Execution lives at:

```text
records/<record-id>/executions/<operation>/<execution-id>/
├── execution.yaml
├── resolved-configuration.yaml
├── execution-environment.yaml          # written at materialization
├── materialization-manifest.tsv
├── manifests/                         # frozen source bindings and runner inputs
├── logs/
├── evidence/
├── artifacts/
├── feedback/
└── worktree/
```

IDs combine the Operation, a Record-local sequence and a random suffix, for
example `synthesis-0002-a91c3f`. Repeating the same Operation/Configuration
always creates a new EDA Run and a new, non-overlapping Execution directory.

Lifecycle transitions are independent for each Execution:

```text
queued -> running -> completed | failed | cancelled
```

- Candidate or dependency failure uses `status=completed`, a numeric score
  within the Task policy range, and
  `failure_kind=candidate_failure|dependency_failure`.
- Infrastructure failure uses `status=failed`, `score=0`, and
  `failure_kind=infrastructure_error`.
- `cancelled` is an explicit lifecycle outcome and need not have Feedback.

An invalid sealed candidate receives bookkeeping Executions for the frozen
Scope, but the candidate-validation gate terminalizes them: no Execution
Workspace is materialized and no Operation worker or EDA process starts.
`status=completed` means authoritative failure Feedback exists; it does not
claim that an EDA tool ran.

Operation Feedback is written before the terminal Execution event, and Scope
Feedback before the terminal EDA Run event. The generic Scope assembly
concatenates the full per-Operation text; Task-specific scoring and final
aggregation are evaluator responsibilities.

## Durable local execution and recovery

The default executable-worker path (Dataset facade, external completions and
`run_eda_scope.sh run`) starts a detached **local EDA owner**. The foreground
client waits for its result; losing that client does not terminate the EDA.
Trusted in-process Python callbacks are non-durable adapters for advanced use
and tests.

Recovery metadata is kept beside the Run and Execution identities:

```text
executions/.state/<eda-run-id>/     owner request, deployment snapshot,
                                  owner/heartbeat, Scope commit and receipt
  scheduler.lock                  exclusive scheduling of the same Run
  finalization.lock               serialized publication and cleanup
  publication-request.json        frozen public context and composition
  public-feedback.json            verified publication receipt, reused on recovery
  startup-failure.json             only for a confirmed pre-dispatch failure
executions/<operation>/<id>/.state/
  tool-preflight/probe-*/          bounded identity/version job and cleanup receipt
  worker-job/                      subprocess dispatch intent and receipt
  phases/{runner,evidence-collector,evaluator}/
                                   independent process identities/receipts
  terminal-commit.json             terminal result and normalized Artifact attributes
  artifact-finalization.json       exact Boolean cleanup transaction
```

These directories are Runtime-only: they are never Agent mounts or public
Feedback, and they may contain deployment locators and the minimal worker
environment. Queries validate the sealed candidate, frozen Plan and deployment
identities. Executable hashes are also checked while EDA is incomplete;
finishing an already completed Scope does not reload its worker or aggregator.
A PID alone is not proof of ownership: local identities also include the Linux
boot ID and process start ticks. Heartbeats describe observed progress; process
identity determines liveness.

Nested managed jobs reuse their parent's detached monitor interpreter, so the
default Operation worker does not start separate Python monitors for Runner,
Collector and Evaluator. Commands still run in separate process groups with
separate logs, dispatch intents, timeouts and receipts; the monitor runs one
thread per active nested job. Its private owner identity uses the Linux thread
ID plus boot ID and start ticks, so losing one thread is detectable even if the
shared process survives. Nested job bindings live in the parent's
`resources.json`, and only its actual child can register them. Nested jobs use
no separate service, queue root or public execution mode.

A dead orchestration worker does not terminate its live nested jobs: the
detached monitor remains until they finish, so a replacement worker can
reconnect. Parent timeout or cancellation stops nested jobs before publication.
If the monitor process is lost, recovery stops the original process groups and
cleans their registered resources without repeating EDA. A monitor lost before
its dispatch intent exists can be restarted; an existing intent is always
treated as uncertain, never as permission to rerun. Standalone callers use the
same monitor implementation in a detached process. Monitor-level diagnostics
for delegated jobs share the parent's `monitor.log`; command stdout/stderr stay
per stage.

- Owner death: reconnect to the same live worker or import its persisted
  result.
- Orchestration-worker death: one bounded restart of the project's checkpointed
  worker may reconnect to its original runner/collector/evaluator jobs.
- A lost process monitor yields an explicit uncertain infrastructure failure;
  the original EDA command is **not** dispatched again.
- Terminal Feedback, event publication, selected public Feedback files and
  retention cleanup are replayed idempotently. Selected attachments are
  published before deferred cleanup, even if the client disconnects. A terminal
  owner receipt with a publication/cleanup failure is reported as
  `recoverable`. Recovery retries finalization without entering the scheduler
  again. Completed publication receipts are verified and reused even after raw
  outputs are gone.
- A genuinely new EDA evaluation requires a new EDA Run/Execution; a newly
  generated candidate requires a new Record. Recovery creates neither.

Advanced local control (ordinary Dataset callers do not need it):

```bash
scripts/run_eda_scope.sh recover "$WORK_ID" "$RECORD_ID" "$EDA_RUN_ID"
scripts/run_eda_scope.sh cancel  "$WORK_ID" "$RECORD_ID" "$EDA_RUN_ID"
scripts/run_eda_scope.sh query   "$WORK_ID" "$RECORD_ID" "$EDA_RUN_ID"
```

Managed cancellation produces numeric infrastructure/0 Feedback and stops owned
process groups. Runners can call `durable_process.register_container(name)`
before launch and attach the returned label. Cleanup checks the exact label and
the full inspected container ID; it never deletes by an unverified name.
Runners that start their own containers should use this registration. Teardown
of daemon-owned or remote jobs started by other providers is not guaranteed.

This is not a Ray/optimizer supervisor, a multi-host failover service or a
machine-boot daemon. EDA-owner recovery is triggered by a waiting or
reconnecting client, or by the explicit command. If the foreground rollout
process disappears, its model rounds and batch journal are not resumed
automatically; the original Record/EDA Feedback remains queryable. A crash in
the short window between the dispatch intent and PID publication is explicitly
uncertain, never permission to rerun EDA.

### Simulation budget versus infrastructure timeout

A Task can distinguish where a native timeout happened. For example, a trusted
simulator wrapper writes a start marker immediately before the simulation run
begins; printed candidate text is not accepted as that evidence.

| Native fact | Task outcome |
|---|---|
| Simulator timed out after the trusted simulation start | completed, candidate_failure, score 0 |
| Timeout before simulation start, or start is unknown | failed, infrastructure_error, score 0 |
| Report/coverage post-processing timeout, missing tool, transport/worker failure | failed, infrastructure_error, score 0 |

The first row means a simulation budget was exhausted, not that an infinite
loop was proven: the testbench may be nonterminating or simply too expensive.
The Feedback text explains this and asks the next round to check termination
and stimulus bounds. The Evidence Collector stays facts-only; the
classification and reward live in the Task evaluator. Other Tasks must supply
their own trusted phase evidence; the Runtime does not infer hardware semantics
from a generic exit code 124.

## Resource budgets

Configurations may set `parameters.resource_limits`; normal Configuration
inheritance, freezing and hashing apply. The shared helper
`scripts/resource_limits.py` only validates and maps limits: it does not
allocate an Execution, supervise a trainer, define scores or create another
report.

The subprocess monitor checks combined phase stdout/stderr (`log_bytes`), the
filesystem reserve (`min_free_bytes`) and, optionally, per-phase Execution tree
size and entry count (`workspace_bytes`, `file_bytes`, `entries`) at its
2-second heartbeat and after process exit. Live scratch files that disappear
between samples are tolerated. Exceeding a guard stops the owned process and
any registered container or lease, retains a structured `resource_failure`
receipt, and marks interrupted output as incomplete. Safe failure summaries
include the limit, value and observation; arbitrary raw exception text stays
private. Resource failures follow the normal Qualification and zero-consumption
rules.

Collector and evaluator child processes also receive the configured
address-space, file-size and descriptor limits through a child-only `prlimit`
wrapper. These are per-process bounds, not a cgroup for a custom process tree.
Final log/path redaction streams UTF-8 with exact ordered substitutions and
cross-chunk matching; binary or invalid UTF-8 output is left untouched. Changed
copies are hash-checked while staged and applied atomically, preserving the
restart checkpoint. No raw log is silently truncated. Public Feedback source
reads are bounded even if a file grows after its size check, and a source
cannot raise the bundle's 64 MiB safety ceiling through `max_bytes`.

The CodeV-R1 container runner uses the shared limit-to-Docker mapping with
these defaults: 1 GiB memory, no swap, 128 PIDs, 64 MiB per file and tmpfs,
256 open files and 768 MiB EDA process address space, plus soft guards of
512 MiB / 4096 entries for the worktree and 64 MiB for phase logs, with a
1 GiB filesystem reserve. Production values come from the frozen
Configuration; running the container helper directly, without a
Configuration, uses an explicit built-in fallback budget. The exact limits are
passed to the in-container command helper and recorded with the native command
evidence. Container daemon logs are disabled; job logs are captured by the
Runtime. Over-budget or unsafe captures are refused, not copied or silently
truncated; their control/resource receipt is saved before capture is
attempted.

Only adapters wired to the shared Docker mapping enforce its cgroup limits;
declaring a number cannot constrain an arbitrary custom or remote EDA runner.
Directory and log checks can overshoot within a sampling interval. They are not
hard volume or inode quotas, they do not garbage-collect old results, and they
cannot guarantee that a diagnostic is written once the physical disk is already
full. Hard disk quotas require separately verified host support; the Runtime
does not change daemon settings or mount shared machines. Full-chip flows need
their own qualified budgets, not the small CodeV defaults.

The facade also supports an optional cumulative `Gym(storage_limits=...)`
admission guard for the whole Workspace root. It reuses the same directory and
free-space samplers, blocks new work rather than killing active EDA, and never
deletes history. See [public API storage limits](public-api.md) for its
sampling, concurrency and request-fault semantics. This host admission policy
is separate from Configuration/Instance identity and does not certify a new EDA
budget.

Changing resource policy changes Configuration/definition identity and may
require a new Qualification. Existing Dataset pins, certificates and
trajectories are never rewritten so that an old result validates a new
environment.

## Environment resolution and worktrees

Environment resolution separates logical Configuration identities from
deployment-local resource locations:

```text
Tool Environment     fixed local tools or immutable container image
Design Snapshot      immutable Design assets + manifest
Prepared Environment optional read-only dependencies/cache residue
Execution Workspace independent writable full-copy view
```

The default administrator mapping is `config/environment-deployments.yaml`
(see [Tool environments](../environments.md)). It may name repository-relative
or absolute host store locations and mutable lookup names such as a local
Docker tag. These locators do not enter public Execution identity; the durable
owner's Runtime-only `.state` saves the deployment snapshot needed to
reconnect. `execution-environment.yaml` records only logical IDs, SHA-256
identities, the resolved immutable image ID and Execution-relative paths.

For a single-platform image moved between Docker storage backends, an
administrator may supply `image_manifest_path`. Its exact bytes must hash to
the pinned Tool Environment SHA, and its configuration descriptor must bind the
runtime `image_id`. This handles manifest-ID versus config-ID reporting without
accepting tag or version equivalence. A changed manifest, an unrelated config
ID or a multi-platform index is rejected. The proof is copied to
`evidence/tool-image-manifest.json`, referenced by the resolved Environment and
rechecked on reuse. Without a proof, the image ID must match exactly.

Install the shared ASCON/ASAP7 dependency snapshot once per deployment (the
Prepared Environment must be declared under `prepared_environments` in the
deployment mapping):

```bash
scripts/provision_environment.py opentitan-iclad26-asap7-rvt-tt
```

The installer fetches the pinned public source commit, extracts only the five
qualified RVT/TT NLDM files, verifies every byte against the checked manifest,
and publishes a read-only directory at the Prepared Environment's
`directory_path`. A second invocation verifies and reuses it; it never
overwrites an invalid store.

Materialize a queued Execution with the low-level interface:

```bash
scripts/manage_execution_environment.sh materialize \
  "$WORK_ID" "$RECORD_ID" "$EXECUTION_ID"
```

Preflight verifies the Provider mapping, required host/container tools, Design
Snapshot and Prepared Environment before EDA becomes runnable. Failure leaves
`status=failed`, `failure_kind=infrastructure_error`, numeric `score=0` and
structured preflight evidence, without setting `started_at`. The Environment
layer prepares facts and evidence; the scheduler/Runtime owns the terminal
transition, including recovery after failure evidence was written.

An unverified, cancelled or lost probe does not authorize
`qualified-failure-zero` consumption merely because the terminal infrastructure
Feedback has score 0. By default, a confirmed terminal unverified failure may
be consumed as an explicitly marked warning-only zero; set
`VERILOGGYM_STRICT_QUALIFICATION=1` to reject it. Cancelled, lost, request and
transport faults are non-consumable in both modes.

Each Tool Environment in the deployment may set `preflight_timeout_seconds`
(integer 1–3600; default **60**). This bounds the complete supervised
identity/version probe, including cache-lock waits, independently of the
candidate's EDA watchdog. Probes use the durable-process supervisor and the
preloaded host launcher. They observe the Run's cancellation file; pre-Run
failure verification has the same finite deadline but no invented Run
identity. Probe output is bounded to less than 1 MiB per stream. Containers are
registered before launch, and exact ownership-label cleanup completes before a
successful probe receipt is accepted.

Container preflight supports only the **default local Docker context**. Ambient
`DOCKER_HOST`, `DOCKER_CONTEXT`, `DOCKER_CONFIG`, `DOCKER_TLS`,
`DOCKER_TLS_VERIFY` and `DOCKER_CERT_PATH` selectors are rejected, as is a saved
non-default context. The deployment schema does not declare arbitrary Docker
contexts or TLS selectors, and the probe never silently switches daemons.
Launch and cleanup use the same selected runtime executable and explicit
default context.

Fixed-image tool probes may be reused across Executions in the same workspace
store. The Runtime still inspects the actual image ID/platform and checks any
OCI identity proof on every call. Only a directly observable local Docker Unix
socket is eligible; the standard `docker.socket` / `docker.service` systemd
activation pair is also supported. The cache binds image identity, requested
executables/version checks, the probe implementation, and the daemon's PID,
start ticks, host boot ID and (when applicable) service InvocationID.
Unobservable local socket proxies and local host tools are not cached.

`<workspaces-root>/.tool-preflight-cache/` is private Runtime state and is never
mounted into an Agent or EDA container. Concurrent callers publish only one
successful receipt per key; a failed or interrupted probe publishes no success.
Altered or unsafe receipts fail closed. This is not a cache of candidate
results, source-tree verification, mounted runner files or current service
health.

Each container Execution saves `tool_environment.preflight` in its
`execution-environment.yaml`: `mode` (`executed` / `reused`), the original
`verified_at`, the current `checked_at`, elapsed preflight time, and proof/key
hashes. Full `verified_versions` are stored alongside, so a reused result never
claims that a new version probe ran. These fields are retained independently of
the private cache and verified when the saved Environment is read.

The Execution Workspace is a full copy:

```text
<execution-id>/
├── execution-environment.yaml
├── materialization-manifest.tsv
└── worktree/
    ├── source/                         # Snapshot + definition assets + candidate
    └── runtime/
        ├── home/
        ├── xdg-cache/
        ├── xdg-config/
        ├── cache/
        ├── build/
        └── tmp/
```

Every Execution receives its own directories and inodes, including sibling RTL
Simulation and Synthesis Executions. The scheduler may obtain ephemeral
absolute paths with `runtime-paths`; that output is never persisted. After
terminal Feedback (or cancellation before EDA), cleanup applies the effective
Boolean retention policy:

```bash
scripts/manage_execution_environment.sh cleanup \
  "$WORK_ID" "$RECORD_ID" "$EXECUTION_ID"
```

Identity files, manifests, preflight evidence and Feedback remain. Derived
Artifacts are left to the dependency scheduler, which retains Synthesis output
until every required Implementation consumer has finished.

## EDA Scope scheduling

The Scheduler is driven through `scripts/run_eda_scope.sh`:

```bash
scripts/run_eda_scope.sh preview "$WORK_ID" "$RECORD_ID" \
  --scope rtl-simulation,synthesis

scripts/run_eda_scope.sh run "$WORK_ID" "$RECORD_ID" \
  --scope rtl-simulation,synthesis \
  --jobs 4 \
  --operation-worker INTERNAL_OPERATION_ADAPTER \
  --scope-aggregator INTERNAL_SCOPE_ADAPTER

scripts/run_eda_scope.sh query "$WORK_ID" "$RECORD_ID" "$EDA_RUN_ID"
```

Ordinary Dataset calls use the Instance's qualified default Configuration for
every selected Operation. Qualification runs and advanced callers may select
another Configuration already registered by the same Instance:

```bash
scripts/run_eda_scope.sh preview "$WORK_ID" "$RECORD_ID" \
  --scope synthesis,implementation \
  --configuration implementation=openroad-orfs-asap7-200ps-u40
```

`--configuration OPERATION=CONFIGURATION_ID` is repeatable. It is not an
arbitrary file or command override: the Runtime rejects Configurations outside
the Scope, unregistered IDs, Operation mismatches, changed Plan input
contracts, and incompatible Synthesis-to-Implementation bindings. Default
Configuration outputs must match the static Plan exactly. A non-default
Configuration may have endpoint-specific outputs (for example, routed DEF
instead of a global-placement database); these actual output types are frozen
into the resolved Plan and must satisfy every selected downstream consumer.
Selected Configurations may declare inherited `dependencies`; these replace
their Operation's incoming control edges, never mandatory Artifact edges (see
[dependency selection](dependency-overrides.md)). The exact selection (or an
empty mapping for the default path) is hashed into the resolved EvaluationPlan
before any Execution is created.

Trusted advanced callers may instead supply a Configuration document that is
not registered by the Instance:

```bash
python3 scripts/validate_protocol_schema.py configuration \
  /experiment/ascon-verilator.yaml

scripts/run_eda_scope.sh preview "$WORK_ID" "$RECORD_ID" \
  --scope rtl-simulation \
  --custom-configuration rtl-simulation=/experiment/ascon-verilator.yaml
```

`--custom-configuration OPERATION=PATH` is repeatable. The input must be a
regular, non-symlink YAML/JSON document conforming to the static Configuration
schema. Its ID must not collide with an Instance-registered ID, and its
Operation, Artifact contract, exact runner/Collector/evaluator references, and
Synthesis-to-Implementation acceptance must fit the Instance's default Plan.
At request time it is canonicalized and copied to
`executions/plans/<eda-run-id>/custom-configurations/<operation>.yaml`; only
that Record-relative path and its hash enter the resolved Plan. The original
host path is never persisted. The standalone validator checks the document
itself; `preview` additionally checks it against the selected Instance, Scope,
Plan and adjacent Configurations.

Advanced inputs may contain an explicit `extends: {id, path, sha256}` instead
of repeating the whole Configuration. Parents can be shared at
Design/Subdesign/Task/Instance `configurations/` scope; lower explicit fields
override the selected ancestor. There is no automatic parent-directory scan.
`parameters`, `environment`, `retention` and `evaluation_policy` merge by key;
lists and complete provider/script identity blocks replace. `null` is a value,
not deletion. See `protocol/schemas/README.md` for exact rules and size limits.

The high-level `custom_configurations` option accepts the same child files.
For ASCON, an explicit opt-in looks like this:

```python
# Run options supplied to VerilogGymDataset(...) or Gym.run(...).
custom_configurations = {
    "opentitan--subdesigns--ascon--tasks--rtl--instances--iclad26": {
        "implementation": (
            "data/designs/opentitan/subdesigns/ascon/tasks/rtl/instances/"
            "iclad26/configurations/openroad-global-placement-dense.yaml"
        )
    }
}
```

Use this with a batch containing that Instance and an EDA Scope containing
`synthesis,implementation`; it does not add that Scope to other Instances. The
corresponding CLI selection is `--custom-configuration implementation=PATH`.
The Task-level
`data/designs/opentitan/subdesigns/ascon/tasks/rtl/configurations/openroad-global-placement-inherit.yaml`
inherits the shared base without physical overrides.

For inherited caller selections, the Runtime freezes a `configuration-bundle`
in the same custom-configuration path: the complete effective document, the
exact parent source text and field provenance. The high-level call freezes this
before any model round, so later parent edits cannot change subsequent rounds.
Flat custom files are snapshotted as full documents. Each inherited Execution's
`resolved-configuration.yaml` includes `configuration_inheritance.sources` and
`field_sources`, and its usual exact byte hash covers those fields too. The
runner and Collector consume the ordinary resolved fields; they do not parse
inheritance themselves.

Default and registered Configurations that use inheritance go through the same
resolver and add their exact parents to the Instance definition closure.

Each resolved node and Execution Evidence identifies its source as
`instance-default`, `instance-registered`, or `user-supplied`. For
user-supplied Configurations the Runtime guarantees validation, snapshotting,
provenance, isolation and explicit failure reporting, but not that their
Provider resolves, their EDA flow succeeds, or their score is comparable with
the qualified Dataset default.

Malformed schema, stale reference hashes, Scope/Artifact-contract mismatches
and invalid dependency bindings are caller input errors and reject the request
before EDA starts; they are not scored as model failures. If an accepted custom
Configuration later fails during Environment resolution or execution, the
normal Runtime path returns `infrastructure_error`, `score=0` and explanatory
text.

`--jobs` accepts any positive integer. It limits simultaneously ready DAG
nodes; it does not change Scope semantics. RTL Simulation and Synthesis are
roots and can run concurrently. Implementation waits only for Synthesis, so a
failed RTL Simulation never blocks it.

Every request first persists and hashes the selected DAG under
`executions/plans/`, the effective Boolean retention policy, and the
append-only EDA Run event. All selected Operations then receive distinct
Execution directories under one `eda_run_id`.

A Synthesis failure terminalizes Implementation as
`completed + dependency_failure + score=0` without invoking its EDA worker.
When Synthesis succeeds, the Scheduler accepts only the Configuration ID/hash
and Artifact type explicitly named by the Implementation Configuration.
Same-Record Implementation calls are serialized; different Records remain
parallel.

The Operation adapter publishes a validated `operation-result`; the Runtime
rehashes every Evidence and Artifact file before producing Operation Feedback.
For normalized Evidence, it also validates the **complete bundle before any
successful Feedback is written**: cross-file source references, repeated fixed
dimensions, comparability dimensions, producer stages, and retention/phase
compatibility. This uses the same Artifact inventory builder as final cleanup,
but only in memory, with every file retained. A small Runtime-owned
`evidence/evidence-validation.yaml` report (status, reason, checked plane
hashes and the hash of the checked inventory entries) is linked in Operation
Feedback; no provisional `artifacts.yaml` or second Artifact authority is
persisted. If any normalized plane exists, all four planes are required.
Executions that publish none of the normalized planes, such as preflight
failures, skip this check.

Invalid Evidence is an `infrastructure_error` with score 0, not a candidate
failure. The scheduler preserves the rejected bytes and the validation report;
the worker's provisional `operation-result` is not authoritative Feedback.
Malformed Evidence can also cause final retention to refuse cleanup, reported
in `artifact_cleanup_errors`. Such files remain available for diagnosis; the
Runtime does not rewrite the evidence to manufacture a valid final manifest.

Deployment-local host locators in wrapper commands and logs are
deterministically replaced with tokens such as `${EXECUTION_DIR}`,
`${HOST_TOOL:python}` and `${PREPARED_ENV:asap7-lib-dir}` before hashing.
Container-internal paths and EDA diagnostics stay complete, and
`evidence/runtime-path-redaction.tsv` records the replacement counts without
persisting the original locators. The Scope adapter owns score aggregation and
publishes a validated `scope-result`. If it fails, the Runtime emits fallback
`score=0` infrastructure Feedback without discarding completed Operation
Feedback.

Worker output attributes (class, stage, media, retention key and sensitivity)
are normalized once, alongside the file hash/size checks, and saved in the
terminal commit keyed by Artifact ID. There is no separate retention TSV or
Artifact-declaration file. Finalization requires the exact committed output
IDs; it does not infer missing attributes from filenames or side files. The
inventory builder only returns a manifest. Finalization derives updated
Execution metadata and the deletion plan from it, using the hashes already
checked during inventory construction. Files changed afterwards are preserved
and reported as cleanup faults.

`scripts/scope_finalization.py` provides one publication/cleanup path for the
scheduler, the durable owner and the in-process Evaluator, covering invalid
candidates, startup failures, reconnects and deferred publication. Both
Execution worktrees and artifacts remain until the Scope completes; selecting
public attachments also delays both until their publication. This can
temporarily use more disk space than cleaning worktrees after each Operation.

Every cleanup operation is attempted independently; errors appear in
`cleanup_errors` or `artifact_cleanup_errors` without changing committed
Feedback. A completed Run can be resumed to retry cleanup without dispatching
its workers again. `cleanup_deferred` stays true until both cleanup steps
succeed. Each retry replaces the cleanup error arrays with its current
failures; dispatch diagnostics stay separate in `execution_errors`. Publication
settings are frozen before the first attempt, and a publication failure
prevents source cleanup.

Artifact retention is applied only after terminal Scope Feedback exists. A
non-retained Synthesis netlist therefore stays available until its final
in-Scope Implementation consumer has finished. For normalized production
Executions, the Runtime then writes `evidence/artifacts.yaml`, stores its
path/SHA-256 in `execution.yaml`, and verifies that all Stage, Observation and
Diagnostic references resolve. Deleted files keep their producer, original
path, hash, size, policy key, reason and deletion time in that final manifest.

Integrity qualification should exercise a clean dependency chain, cross-file
Evidence corruption and artifact replacement after successful producer
Feedback. An integrity fault must prevent the consumer from starting, preserve
the original producer result, and retain the altered evidence for audit.
Instance-specific fault-injection harnesses are not included in this
repository.
