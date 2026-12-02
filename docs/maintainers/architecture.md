# Runtime architecture (maintainers)

The data model is `Design / Subdesign / Task / Instance / Configuration` and
`Workspace / Record / Execution` (see [Concepts](../concepts.md)).
Ordinary callers use the public `veriloggym` package. The `scripts/` directory
holds the command-line entry points (`python3 scripts/<command>.py`) and the
runtime modules behind them, imported as `veriloggym._runtime.<module>`; file
names below without a `veriloggym/` prefix are in `scripts/`. All commands in the guides
assume the repository root as the working directory. Task data (Designs,
Instances, Registry, Qualification records) comes from the separately
distributed [data pack](../data.md).

## Reading map

| Concern | Guide | Implementation owner |
| --- | --- | --- |
| Published definitions, source snapshots and closure | [Published layout](../reference/published-layout.md) | Registry, Design/Task definitions |
| Train/Test/Validation, sampling and admission | [Datasets](../reference/datasets.md) | `veriloggym/dataset_registry.py`, `veriloggym/dataset.py`; `build_dataset.py` for authoring |
| Model rounds and external candidate submission | [Public API](../reference/public-api.md) | `veriloggym/api.py`, `veriloggym/completions.py` |
| Split-host deployment, SSH access and relay lifecycle | [Deployment handbook](../deployment.md) | `scripts/deployment/` wraps the remote bridge and durable process |
| Candidate evaluation, reconnect and result publication | [Public API](../reference/public-api.md) | `veriloggym/evaluation.py`, `veriloggym/feedback_history.py` |
| Candidate edit/seal/validate, branches and stored files | [Records](../reference/records.md) | `protocol_runtime.py`, `candidate_files.py` |
| EDA stages, Configuration, scheduling and environments | [Executions](../reference/executions.md) | scheduler, environment runtime, operation worker |
| Collector facts, evaluator ownership and retention | [Evidence](../reference/evidence.md) | Task collectors/evaluators, protocol catalogs |
| Advanced control dependencies | [Dependency overrides](../reference/dependency-overrides.md) | `dependency_overrides.py` |
| Public multi-file Feedback and waveform selection | [Feedback packages](../reference/feedback-packages.md) | `veriloggym/feedback_packages.py` |
| Authoring vs generated vs frozen files | [Definition authoring](../reference/definition-authoring.md) | Instance author, Registry, Runtime |

## Library boundaries

Library code imports the runtime as `veriloggym._runtime.<module>`. The
`veriloggym._runtime` package has no modules of its own: its `__path__` points
at `scripts/`, which is why SiliconGym must be installed in editable mode from
a clone (a non-editable install stops at import with a clear error). Importing
`veriloggym` or `veriloggym._runtime` never modifies `sys.path`. `veriloggym`
loads each public name directly from its defining module on demand.

`_bootstrap.py` keeps one module identity per runtime module:

- Library imports never touch `sys.path` and never register bare module names.
- A standalone command (`python3 scripts/<command>.py`) imports `_bootstrap` by
  its bare name first. It appends the repository root to `sys.path` (appended,
  so it never shadows the caller's modules) and registers the running file
  under its package name, so the command and the library share one module
  object.
- Task runners that put `scripts/` on `sys.path` themselves and import bare
  module names share the same module objects as `veriloggym._runtime.<module>`.

New callers should use the qualified `veriloggym._runtime.<module>` imports.

Dataset and public data types do not load Runtime, Scheduler or the Dataset
CLI. `load_request` and `load_trajectory` live with their query
implementations. Request, trajectory and public Feedback reads do not load
Runtime, Registry builders, Configuration resolution, Gym, the scheduler or
provisioning. They verify stored identities and pinned content without
requiring the current Instance definition. The candidate evaluator is
independent of the Gym facade and the external-completion session.

`record_store.py` owns stored paths, Workspace/Record contexts, candidate
integrity checks, event reads and atomic document writes. History readers and
Runtime import those primitives directly. Runtime owns live definition checks,
locks and lifecycle transitions.

`validate_protocol_schema.read_document` parses and hashes one bounded byte
buffer; pinned references validate that buffer before parsing. Dataset identity
uses the same bytes as its admitted document. Every independent read checks the
current file contents again. Definition metadata and Operation Feedback use the
same read boundary. Plan readers bind an expected source hash inside the reader
and its closure cache; configurations keep their own inheritance-aware
reference checks. Opaque sources and executables use streaming hashes.

`veriloggym/contracts.py` owns pure identifier/path, EDA Scope, Feedback
semantic rules and cycle detection. It uses only the standard library and never
imports the schema loader, API, scheduler or runtime. Validators, runtime and
Feedback publishers import these rules directly.

`veriloggym/registry.py` owns Instance Registry rows and parsing. Dataset
policy, Registry construction and Runtime share that reader; the Dataset facade
keeps its `DatasetError` boundary. Parsing is cached by current file contents,
with immutable rows and a separate mapping for each reader. Reading a Registry
does not load Dataset admission or the execution runtime.

`veriloggym/qualifications.py` owns certificate rows, index metadata parsing,
and live certificate/reference verification. The index writer uses the same
reader and the standard Instance Registry parser; duplicate IDs and malformed
rows are errors at both entry points.

`veriloggym/dataset_registry.py` owns member admission and Dataset policy. A
member check returns its decision and verified certificates together, so detail
queries reuse the proof already checked in that query. Gym batch admission,
ordered Dataset selection and automatic construction call this same member
check. Automatic construction keeps candidate decisions and rejection reasons,
then validates the generated structure and split allocation without rereading
proofs. Broken definitions or evidence abort construction. Every new check reads
live evidence; no verified-file cache survives between queries. Whole-index
verification is explicit: `build_dataset.py audit-qualifications`. The CLI owns
split allocation, serialization and arguments, and is not imported by readers.

`configuration_resolver.py` resolves inheritance and owns `FrozenConfiguration`:
validated bytes with copied document views. Frozen bundle schema validation
checks merged values, exact source bytes and field provenance once; readers use
the included configuration after that check. `evaluation_plan.py` owns
`ConfigurationSelection` and read-only plan compilation, including scope,
configuration identity, artifact compatibility and dependency checks. It does
not import the runtime or create Workspaces, Records or EDA Runs.

`veriloggym/eda_config.py` merges Dataset snapshots with explicit choices once
per unique Instance. Gym preflights these selections before invoking a model;
external sessions reuse the admitted selections for all candidates. CLI flags
are parsed only at CLI boundaries. Python orchestration passes typed selections
in memory; only an EDA Run writes its authoritative configuration snapshots.

The Python API calls workspace/record creation as library functions. Runtime
owns locks, IDs, publication ordering and recovery journals. Internal (private)
APIs carry no compatibility guarantee and change together with their call sites.

## Execution lifecycle

Execution transitions and their recovery live together in `protocol_runtime.py`.
`finish_execution`, `fail_execution_preflight` and both cancellation paths use
one terminal commit: validate the result, save its private write-ahead record,
publish Feedback when present, update the Execution, then append its event.
Cancellation has no score or Feedback. Replaying a commit preserves its saved
result and later Artifact retention metadata.

`reconcile_eda_run(record, eda_run_id)` repairs orphan creation and saved
commits; it does not start a queued Run. `eda_scheduler.py` explicitly starts
admitted queued work before dispatch. Recovery requires a saved terminal commit
instead of inferring one from an incomplete terminal document.

`operation_worker.py` owns runner/collector/evaluator dispatch, Evidence
ownership and result publication. `runner_context.py` prepares their shared
inputs once: it verifies the Environment resolution and Configuration binding,
then publishes the initial files and initialization checkpoint. Reentry checks
immutable inputs and preserves phase Evidence. One parameter projection supplies
JSON, scalar variables and fixed Evidence dimensions; collisions are rejected.
Data-pack aliases and provisional retention names are resolved at this boundary.

Artifact attributes are normalized once and saved with the same terminal
commit. Inventory calculation reads those attributes and returns a manifest; it
does not write side files or mutate the caller's Execution. Retention plans
reuse the manifest's checked hashes instead of re-reading files to authorize
deletion. A terminal Run with verified Scope Feedback is required for cleanup.

All completed scheduler paths use one cleanup exit, including startup failures,
invalid candidates and reconnects. Worktrees and artifacts are collected after
the Scope finishes, or after selected public attachments have been published.
This keeps temporary worktrees longer than per-Operation cleanup. Cleanup
errors are returned separately; one failure does not block the other cleanup
steps or invalidate the published score.

## Candidate evaluation

`veriloggym/evaluation.py` owns one sealed-candidate workflow used by both Gym
rounds and external completions: reconnect or dispatch, read verified terminal
Feedback and summarize the persisted model result. It shares
`scope_finalization.py` with the scheduler and durable owner for
publication and cleanup. The callers own generation, candidate admission,
rounds/groups and request completion; they do not implement another evaluation
or publication sequence.

The evaluator holds EDA settings and receives the Record, Registry and request
journal explicitly. Request-failure qualification receives only its Registry
and deployment path; neither helper receives a Gym/session object. Round
identity, model timing and adapter identity come from the stored model result,
while score/text come from verified terminal Feedback. The publisher accepts
the Run identity and reads that same source directly. Completed durable-owner
receipts are reused after cleanup. A completed Scope with failed publication or
cleanup resumes those steps under the owner lock; a partial reservation is not
a new Run. Publication settings and receipts are persisted before cleanup.

Custom adapters are supplied through the Gym constructor. Advanced callers that
deliberately alter EDA settings use `gym.evaluator`.

## Script responsibilities

- `create_work.sh`, `create_record.sh`, `seal_record.sh`, `fork_record.sh`,
  `replay_record.sh`, `manage_eda_run.sh`: stable CLI adapters to the Python
  Runtime. They deliberately do not implement a second metadata format.
- `run_eda_scope.sh`: dependency-aware execution entry point.
  `manage_execution_environment.sh` operates execution-local environments.
- `protocol_runtime.py`, `environment_runtime.py` and `eda_scheduler.py` own
  lifecycle and materialization. Task-facing shell helpers in `lib/` serve
  runner integrations.
- `build_assets_manifest.sh`, `prepare_design_assets.sh`: source snapshot authoring.
- `build_instance_registry.py`, `build_qualification_registry.py`,
  `publish_qualification.py`: definition indexing and evidence-based admission.
  A hash refresh is not Qualification.
- `validate_protocol_schema.py`: central schema/semantic validation and its
  content-keyed validation cache. [Schema groups](../../protocol/schemas/README.md#organization)
  separate core contracts from optional extensions and governance; optional
  groups load only when requested.
- `file_io.py`: bounded byte/document IO and atomic publication; it does not
  import Runtime or schema validators.
- `request_faults.py`: small, append-only request/transport fault observations;
  public summaries exclude private exception text. These are not EDA results
  and cannot authorize training zeros.
- `evaluation_outcomes.py`: the shared terminal-result/Qualification
  consumption boundary. Terminal, identity-bound infrastructure/dependency
  failures without a matching Qualification are warning-only by default and
  keep `qualification=null` plus `training_classification=null`; set
  `VERILOGGYM_STRICT_QUALIFICATION=1` to reject them instead.

Dataset, Agent sandbox and public data carriers have separate modules.
`veriloggym.api` owns Gym run/round orchestration; `veriloggym/evaluation.py`
owns common candidate evaluation. `candidate_files.py` owns tree encoding and
fingerprints; sealing, legality checks, locks and Record transitions stay in
`protocol_runtime.py`.

## Capabilities and boundaries

The public facade supports admitted sampling, isolated CommandModelAdapter
rollouts, queryable requests/trajectories and selected public Feedback files.
`ExternalCompletionSession` also accepts trusted external-trainer completions
and records sibling candidates and explicit React parents. Runtime owns durable
local EDA processes. The facade is not an optimizer supervisor or an
authenticated remote service.

Published default tool chains are qualified per Instance/configuration. Custom
configurations do not acquire a certificate by inheriting a default. Existing
records and certificates are not rewritten when source code changes.
