# SiliconGym protocol schemas

These JSON Schema Draft 2020-12 contracts validate the YAML/JSON documents used
by SiliconGym. They describe authored definitions, generated runtime records,
and public API results; they are not all user configuration files. Concrete
Instance definitions and deployment configurations are supplied separately.

## Organization

There are 41 schema JSON files: 37 at the root (including `common`), three
extension files and one governance library. One file can hold several named
document kinds, so the file count is not the number of CLI kinds. The root
contains the shared runtime set; some embedded contracts apply only to specific
options.

| Location | Purpose | Loading |
| --- | --- | --- |
| `*.schema.json` | Authoring, execution, evidence and basic public calls | Available to the core validator |
| `common.schema.json#/$defs` | Shared values, timing, inheritance and trajectory handles | Reused across groups |
| [`extensions/feedback/feedback.schema.json`](extensions/feedback/feedback.schema.json) | Public publications, history grants, composition and bundles | On first use of a Feedback kind |
| [`extensions/hf/`](extensions/hf/) | `public-instance` and `hf-export` views | On first use of an HF kind |
| [`governance/qualification.schema.json`](governance/qualification.schema.json) | Qualification certificates and Agent-view audits | When qualification/admission checks use them |

Core document validation does not read the extension or governance
directories. Missing or malformed files in those groups do not block core
validation; requesting a kind from a missing or broken group fails.
Qualification remains mandatory wherever training admission requires it. See
the [extension guide](extensions/README.md) and the
[governance guide](governance/README.md).

Disk layout is independent of identity: schema `$id` values are
`https://veriloggym.org/` URLs, and CLI kind names do not depend on file
location. Small contracts select embedded resources in their owning schema:

| CLI kind | Definition |
| --- | --- |
| `runtime-timing` | `common#/$defs/runtimeTiming` |
| `configuration-inheritance` | `common#/$defs/configurationInheritance` |
| `trajectory-handle` | `common#/$defs/trajectoryHandle` |
| `configuration-bundle` | `configuration#/$defs/frozenBundle` |
| `dataset-eda-config` | `dataset-batch#/$defs/edaConfiguration` |
| `dependency-override` | `resolved-evaluation-plan#/$defs/dependencyOverride` |

Each embedded resource carries its own absolute `$id`, including those in the
Feedback and qualification libraries. External validators should register
canonical IDs and embedded resources rather than infer IDs from disk paths.
Select a document kind or its canonical ID; the Feedback and qualification
library wrappers reject direct document validation until an embedded resource
is selected. Bundled resolution is entirely local.

## Which contracts belong together?

- **Definition authoring:** `instance`, `agent-interface`, `source-bindings`,
  `provenance`, `evaluation-plan`, `evaluation-policy` and `configuration`.
  Start with the [authoring guide](../../docs/reference/definition-authoring.md).
- **Execution and evidence:** Workspace/Record/Execution lifecycle documents,
  frozen resolved configurations and plans, Environment checks, worker results,
  diagnostics, Artifact manifests and metric/unit/retention catalogs.
- **Public calls:** Dataset batches, request journals, trajectory handles and
  batch Feedback; group results and authorized history/files are in the Feedback
  extension. Public projections enforce different visibility from internal
  runtime records.
- **Qualification:** `qualification-result` and `agent-view-audit` bind checks
  to exact definitions, configurations, environments and suites. Schema validity
  does not establish executability, score correctness or oracle isolation.

Authored and resolved Configurations share field definitions but have
different required fields and provider identities. Worker results and runtime
Feedback are also distinct: Runtime validates and hashes Evidence before
publishing Feedback. There is no generic result object spanning these
documents.

Shared definitions centralize Configuration secret references, accepted
Synthesis inputs and Observation targets, Instance/Registry identities, Prepared
Environment exports, nonnegative scores, nonempty messages and Feedback options.
Each containing document still controls its own required fields, lifecycle and
semantic checks. For implementation ownership see the
[maintainer map](../../docs/maintainers/architecture.md).

## Validate a document

```bash
scripts/validate_protocol_schema.py instance path/to/instance.yaml
scripts/validate_protocol_schema.py evaluation-plan path/to/evaluation-plan.yaml
scripts/validate_protocol_schema.py eda-run-log path/to/executions/runs.tsv
scripts/validate_protocol_schema.py evidence-bundle path/to/execution/evidence
scripts/validate_protocol_schema.py metric-catalog protocol/catalogs/metrics.yaml
scripts/validate_protocol_schema.py resolved-dataset data/datasets/<dataset-id>/dataset.yaml
scripts/validate_protocol_schema.py dataset-batch path/to/batch.yaml
scripts/validate_protocol_schema.py batch-feedback path/to/feedback.yaml
scripts/validate_protocol_schema.py public-feedback path/to/public-feedback.json
scripts/validate_protocol_schema.py feedback-history path/to/feedback/history.json
scripts/validate_protocol_schema.py qualification-result \
  data/registry/qualifications/results/<qualification-id>.yaml
scripts/validate_protocol_schema.py agent-view-audit \
  data/registry/qualifications/audits/<instance-id>.yaml
```

The validator requires Python 3.12 or newer and the core dependencies
installed by `python3 -m pip install -e .`. It performs JSON Schema validation
plus protocol checks that JSON Schema alone cannot express: reversible
Instance IDs, safe relative paths, DAG validity, Scope/dependency closure, lifecycle invariants,
secret-field rejection, Feedback membership and append-only EDA Run event
transitions.

## Core document kinds and structured-file validators

| CLI kind | File role |
| --- | --- |
| `artifact-manifest` | Final post-retention Artifact authority for one Execution |
| `instance` | Identity/types and four pinned references in the seven-file authoring format |
| `agent-interface` | Public file/mount authorization and editable candidate contract |
| `source-bindings` | Snapshot, candidate placement, fixed inputs and private dependency closure |
| `provenance` | Original source metadata, separate from Dataset membership |
| `evaluation-policy` | Shared Task score range, parameters and scope aggregator |
| `definition-dependency-manifest` | Exact content-addressed indirect files that complete one Instance definition closure |
| `configuration` | Static logical EDA Configuration, optionally including control dependencies and an Evidence Collector hook |
| `configuration-inheritance` | Exact base-first source snapshots and effective-field provenance |
| `configuration-bundle` | Internal frozen caller Configuration and its complete inheritance chain |
| `diagnostic-item` | One structured diagnostic row used by a diagnostic list |
| `evidence-identity` | Shared immutable identity and fixed dimensions for one Evidence bundle |
| `metric-catalog` | Public metric definitions and comparability requirements |
| `unit-catalog` | Public unit quantities and conversion metadata |
| `retention-catalog` | Canonical Boolean retention keys, defaults, and migration aliases |
| `evaluation-plan` | Default Operation DAG and supported EDA Scopes |
| `resolved-evaluation-plan` | Scope-selected immutable DAG for one EDA Run |
| `resolved-dataset` | Auditable Train/Test/optional Validation membership and selection facts |
| `dataset-batch` | One deterministic, paged, no-replacement sample from a resolved Dataset |
| `dataset-eda-config` | Optional Dataset-side Instance/stage selection table (`file` or `registered`); not split membership |
| `batch-feedback` | Ordered terminal result and full Record/Execution identities for one synchronous batch |
| `gym-request` | Admitted public-call journal and hash-bound terminal Feedback |
| `request-fault` | Sanitized observation of a request or transport failure |
| `request-result` | Bound result for an admitted candidate whose dispatch failed before an EDA Run |
| `runtime-timing` | Embedded observed timestamps and monotonic durations in `common` |
| `trajectory-handle` | Portable locator for a Workspace and optional terminal Record |
| `dependency-override` | Per-run control dependencies, subject to mandatory Artifact edges |
| `candidate-validation` | Candidate legality checks and sealed candidate identity |
| `model-run` | Observed model invocation and candidate sealing outcome |
| `workspace` | One immutable Instance/definition binding |
| `record` | Draft or sealed candidate checkpoint |
| `execution` | One append-only Operation attempt |
| `resolved-configuration` | Full non-secret Configuration used by one Execution |
| `retention-policy` | Effective Boolean retention policy for one EDA Run |
| `operation-feedback` | Immediate Feedback for one Execution |
| `scope-feedback` | Unique terminal Feedback for one EDA Run |
| `operation-result` | Internal authoritative result returned by an Operation worker |
| `scope-result` | Internal scalar/text result returned by a Scope aggregator |
| `eda-run-event` | Parsed form of one EDA Run event row |
| `eda-run-log` | Complete `executions/runs.tsv` event log |
| `environment-deployment` | Administrator mapping from logical identities to local resources |
| `environment-resolution` | Non-secret four-layer Environment evidence for one Execution |
| `environment-preflight` | Passed/failed checks performed before EDA can start |
| `stage-table` | Exact TSV process-stage lifecycle table |
| `observation-table` | Exact TSV long table of typed EDA observations |
| `diagnostic-list` | JSONL list of structured diagnostics |
| `evidence-bundle` | Cross-validates Identity plus all four Evidence planes and their references |

## Extension and governance document kinds

Each kind validates its own document shape and visibility. Related definitions
that share one library file are not interchangeable.

| CLI kind | Role |
| --- | --- |
| `agent-view-audit` | Static answer-disclosure plus explicitly asserted semantic/runtime isolation checks |
| `public-feedback` | Agent-visible identity plus unchanged score/text from one completed EDA Run |
| `feedback-history` | Frozen model-invocation grant to specific same-request ancestor publications |
| `feedback-composition` | Explicit selection and retention of agent-visible Feedback files |
| `feedback-bundle` | Hash-bound manifest of one published Feedback file set |
| `qualification-result` | Immutable, evidence-backed per-Instance/Scope Qualification facets and key |

The HF extension adds `public-instance` and `hf-export` (see the
[extension guide](extensions/README.md)). Extensions add no core authoring
files.

`resolved-configuration.yaml` does not contain its own hash. The
`configuration_sha256` in `execution.yaml` is the SHA-256 of the exact resolved
Configuration file bytes. This avoids a self-referential hash.

All `definitionReference.path` values use logical project-relative paths.
The logical `designs/`, `registry/` and `datasets/` roots map underneath `data/`;
they are not relative to the referencing YAML's directory.
Candidate paths are relative to Record `runfiles/`; candidate destination paths
are relative to the Design Snapshot root. Runtime output and Feedback paths are
relative to their owning Record or Execution as stated by the containing field.
Backslashes, absolute paths and `.`/`..` segments are rejected.

`source-bindings.yaml` explicitly references shared `definition-dependency-manifest` files and any Instance-local indirect dependencies.
These manifests list regular, non-symlink files with exact SHA-256 identities;
they are compositional at the Instance level and never imply directory
recursion. The Registry adds direct schema-known references automatically and
uses dependency manifests for convention-based inputs such as validators,
agent source maps, runner profiles, compatibility overlays and scripts sourced
or invoked by a registered runner. Definition-owned overlay files that are not
declared cause Registry construction to fail.

The EDA Run's effective Boolean policy is copied to
`executions/keep-policies/<eda-run-id>.yaml`. Its path and byte hash are recorded by the
`requested` event, so later Configuration changes cannot alter the audit trail.
The selected DAG is similarly copied to `executions/plans/<eda-run-id>.yaml`;
the request event records its exact path and byte hash. An interrupted scheduler
therefore never reconstructs dependencies from current repository state.

Configuration `parameters` remain extensible, but secret-bearing keys or values
are rejected recursively. Optional `evaluation_policy` holds scalar verdict
rules separately from physical knobs. Optional `operating_point` declares
purpose (`stress`, `nominal`, or `exploratory`), timing-target confidence and
the metric-comparison boundary. Credentials, tokens, private keys and other
secrets must be supplied through `secret_refs`; only the logical reference is
persisted.
The `environment` map is an explicit non-secret allowlist, not a process
environment dump.

## Explicit Configuration inheritance

An optional `extends: {id, path, sha256}` names one exact parent. Without it,
the Configuration is a complete standalone document. With it, the child requires `schema_version`, `configuration_id`, and
`operation`; omitted execution fields inherit. A complete resolved document
is validated after each merge. Standalone `configuration` schema validation
checks the child's shape; Registry/Runtime resolution also verifies parent
bytes, the complete merged configuration and its selected executable references.

Parents reside in explicitly referenced `configurations/` directories at
Design, Subdesign, Task or Instance scope. A hierarchy-owned child may use the
same or an ancestor scope, not a sibling branch or descendant. There is no
directory search, automatic same-name lookup or multiple inheritance. A caller
file outside that hierarchy can explicitly extend a project Configuration.
Same IDs across layers are allowed; an Instance's registered selections must
still have unique IDs, and caller IDs still cannot collide with them.

- `parameters`, `environment`, `retention`, `evaluation_policy` recursively
  merge mappings. A supplied child leaf replaces its parent leaf.
- Arrays replace as a whole, including `dependencies`, `observation_targets`, artifact lists
  and Synthesis acceptance. `[]` is an empty replacement if the schema allows it.
- Other blocks replace atomically. A provider, runner or other content-pinned
  reference must be supplied completely, never a new ID with an inherited hash.
- `null` is a literal schema-valid value, not deletion. An empty merged map is
  a no-op. There is no deletion directive; use a separate complete Configuration
  when omission rather than replacement is required.
- Unknown top-level fields, duplicate YAML keys, bad paths/hashes/IDs, cycles,
  cross-Operation parents and incompatible Artifact bindings are rejected.
  `parameters` remains provider-extensible, not a universal EDA parameter schema.
  At most 16 source layers, 1 MiB per source and 8 MiB per frozen input are accepted.

Registry definitions include exact referenced parent files and the **effective**
runner/evaluator/Collector references. Convention-based indirect runtime inputs
require explicit dependency manifests. Unreferenced sibling
configuration files and maintainer READMEs do not become implicit dependencies.
Changing any bytes of a selected parent, even a comment or overridden field,
requires updating its pin; this is file-level identity, not semantic hashing.

Inherited executions add `configuration_inheritance` to
`resolved-configuration.yaml`. `sources` saves exact UTF-8 source text and
`id/path/sha256` base-first. `field_sources` maps JSON Pointers such as
`/parameters/core_utilization_percent` to an index in `sources`; arrays and
empty maps are leaves. Rebuilding the merge must reproduce both every effective
static field and its provenance. Runtime-added identity/timestamps and the
separate EDA Run keep-policy override are not inherited static fields.

An inherited custom input is internally frozen as a `configuration-bundle`,
first once per Gym call and then in each EDA Run's custom-config path.
It holds the effective Configuration plus source/provenance snapshots. Its exact
bytes are hashed by the Plan reference. No later round reads the original parent
files for that selection. The caller root has the fixed provenance alias
`caller-configuration.yaml`, not an absolute host path. Bundles are Runtime
snapshots, not another format Instance authors must maintain.

Registered inherited selections remain pinned by their leaf reference and
transitive definition closure; each Execution freezes the effective values.
Custom inheritance does not mutate defaults, qualify the selected flow, waive
Synthesis compatibility, grant Agent access to configuration files, or change
the published default dependency graph. All source YAML must be non-secret,
including comments, because exact source text is retained for audit.

Optional Configuration `dependencies` lists `{upstream, condition}` incoming
control edges of its own Operation. Conditions are `after` (wait for terminal)
and `success` (terminal completion with no failure kind). Omission inherits,
an explicit child list replaces the parent list, and `[]` clears controls.
When the whole chain omits the field, the Operation has no optional control
edges. Authoring Plans do not declare dependencies. A per-run
`dependency-override` supersedes Configuration controls.
The Runtime always restores mandatory Artifact edges and checks Synthesis
identity compatibility. Control lists cannot remove required data inputs.

Without a per-run override, the resolved plan saves
`configuration_dependencies.declarations` and `effective_edges`.
Every resolved Execution saves its effective `dependencies`, if declared, and
must match the frozen graph; inherited provenance identifies `/dependencies`.
The resolved schema rejects simultaneous Configuration and per-run graph
authorities. Instance and Plan definitions cannot declare control dependencies.
Cycle, duplicate/self, missing producer and outside-Scope dependencies are
rejected. Registry checks all advertised default scopes; Gym checks selected
configurations before invoking the model, without expanding Dataset scope.
See [dependency rules](../../docs/reference/dependency-overrides.md) for examples.

Optional `observation_targets` bind manual targets to stable `observation_id`
values. Each entry declares a numeric target, its unit, and whether success
means `at-least` or `at-most`. The resolved Configuration is the authority. An
Evidence Collector may copy the metadata into the corresponding Observation;
the worker verifies that it was not invented or changed. Neither component
computes a score.

Deployment documents are deliberately not copied into Records. They may contain
repository-relative store paths and mutable lookup names needed by an
administrator. An Execution persists only `execution-environment.yaml`: logical
Tool/Design/Prepared identities, immutable runtime ID, verified execution
platform, observed version-probe output and hashes, candidate hash and
Execution-relative worktree paths. Host absolute paths are derived on demand by
the internal scheduler and are never part of the trajectory. Deployment-local
mutable image references are not persisted.

## EDA Scope

The three Operations are `rtl-simulation`, `synthesis` and
`implementation`. A Scope is a set; YAML order has no semantic meaning. The
five legal sets are:

```text
rtl-simulation
synthesis
rtl-simulation + synthesis
synthesis + implementation
rtl-simulation + synthesis + implementation
```

Serialized control files use the canonical order shown above:
`rtl-simulation,synthesis,implementation`.

## `executions/runs.tsv`

The event log has the exact header below. It is created before the first
Execution of the first EDA Run. `-` is the only null encoding; comma-separated
Operation lists have no spaces.

```text
schema_version	event_seq	eda_run_id	event	timestamp	status	requested_scope	evaluation_plan_id	evaluation_plan_sha256	resolved_plan_path	resolved_plan_sha256	expected_operations	execution_id	operation	failure_kind	retention_policy_path	retention_policy_sha256	scope_feedback_path	scope_feedback_sha256
```

Each EDA Run starts with `requested` sequence 1. Later events are `started`,
`execution-created`, `execution-terminal`, and one terminal `completed`,
`failed` or `cancelled` event. Immutable request fields occur only in the first
row. One EDA Run creates exactly one Execution for each requested
Operation. A `completed` row is legal only after all of them are terminal, and
it must name the unique Scope Feedback. Multiple EDA Runs may be interleaved in
the same file; sequence numbers are per `eda_run_id`.

## Worker boundary

The Scheduler does not interpret a runner process exit as a task verdict. An
Operation adapter returns a validated `operation-result` containing lifecycle
status, failure kind, score, complete diagnostic text, Evidence paths and
Artifact paths. The Runtime hashes the named files itself before publishing
Operation Feedback. A Scope adapter then returns only task-owned `score + text`;
the Runtime assembles the final traceable Scope Feedback envelope.

Absolute worktree, Prepared Environment and input Artifact paths are supplied
ephemerally to trusted workers. They are never written into Record protocol
documents. Worker subprocesses receive a minimal allowlisted environment rather
than the caller's complete process environment.

A Configuration may declare an optional `evidence_collector` exact definition
reference. The production worker then runs `runner -> Evidence Collector ->
Task evaluator`, even when the runner returns nonzero so compile/elaboration
failures can become structured diagnostics. Collector stdout, stderr, and exit
code are persisted; Collector failure is infrastructure failure. The worker
prevents the Collector from changing Evidence Identity or runner-owned Stages,
and prevents the Task evaluator from modifying Collector-published
Identity/Stage/Observation/Diagnostic bytes. Configurations without this field
use the combined path, in which the Task evaluator also produces the Evidence.

## Execution Evidence bundle

The Evidence bundle uses fixed names under an Execution's `evidence/`
directory:

```text
identity.yaml
stages.tsv
observations.tsv
diagnostics.jsonl
artifacts.yaml
```

`identity.yaml` stores the Execution/Configuration/candidate/Environment/runner
identity and fixed comparison dimensions shared by every row; when present it
also records the Evidence Collector ID/hash. `stages.tsv`
stores process facts and refers to command/log Artifact IDs. It
does not contain a mutable `log_retained` snapshot. `observations.tsv` is a
long table with typed values, explicit missing-value states, units, roles,
comparability, dimensions, and provenance. `diagnostics.jsonl` retains the raw
message plus stable severity, disposition, location, context, and source
references. `artifacts.yaml` is written after downstream consumption and
retention cleanup and is the sole final Artifact-state authority. Its bytes are
content-addressed by the terminal Execution document; Operation Feedback is
intentionally produced earlier and does not claim a pre-cleanup Artifact
snapshot is final.

The exact Stage header is:

```text
schema_version	stage_id	parent_stage_id	phase	target	case_id	runner_id	tool_id	started_at	finished_at	process_status	exit_code	command_artifact_id	log_artifact_id
```

The exact Observation header is:

```text
schema_version	observation_id	stage_id	metric_id	availability	value_type	value	max	target	target_relation	unit	raw_value	raw_unit	value_role	comparability	subject	dimensions	source_refs
```

`-` is the only TSV null encoding. JSON-valued cells use compact canonical JSON
without TSV quoting. The bundle validator checks catalog conformance, fixed vs.
row dimension ownership, retention class/phase compatibility, all Stage,
Observation, Diagnostic, and Artifact references, and cyclic Observation
provenance. Public catalogs live in [`../catalogs/`](../catalogs/README.md).
The [Evidence guide](../../docs/reference/evidence.md) explains collector and
evaluator ownership.

`max` is an optional natural or representation-specific upper bound collected
with the metric, such as `1` for a ratio. `target` is an optional goal copied
from the resolved Configuration; it must be paired with
`target_relation=at-least|at-most`. A missing bound uses `-`. These columns are
Evidence metadata, not a score.

## Validation

Use `scripts/validate_protocol_schema.py` to validate a document kind or a
complete Evidence bundle. Protocol test documents are generated in temporary
directories by [`tests/protocol_test_bundle.py`](../../tests/protocol_test_bundle.py);
they are test inputs, not public examples. Runnable Design definitions are
supplied separately under `data/designs/` (see the [data guide](../../docs/data.md));
Runtime evidence stays under ignored Workspaces.
