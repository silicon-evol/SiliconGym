# Instance definition format

This page describes the files that define an Instance, how candidate files are
bound to EDA inputs and to the model's view, and the rules for dependencies,
completeness and Qualification. Read it when adding Designs, Tasks or
Instances. Terms follow [Concepts](../concepts.md).

## The seven files

Each Instance is defined by the seven files below; no other Instance format is
accepted. Seven is a split of responsibilities, not a hard file limit: extra
Configurations, oracles and overlays are allowed.

| File | Sole responsibility |
| --- | --- |
| `instance.yaml` | ID, types, four exact references to provenance, Agent interface, source bindings and Plan |
| `provenance.yaml` | Original source/revision/row/split/license; not current Dataset membership |
| `agent-interface.yaml` | Public task-file references, source ranges to copy and mount read-only, candidate IDs/paths/roles/required flags |
| `source-bindings.yaml` | Immutable Snapshot, candidate-ID → EDA destination bindings, fixed input hashes, private oracle and explicit indirect dependencies |
| `evaluation-plan.yaml` | Available Configuration references, node → Configuration ID selection, scopes and evaluation policy reference |
| `agent-files/task.md` | Public question/specification |
| `configurations/rtl-simulation.yaml` | Tool/provider, runner/collector/evaluator, parameters, targets, dependencies and retention |

References beginning `designs/`, `shared/`, `datasets/` or `registry/` are
relative to `data/`; `scripts/` and `config/` are repository-relative. All
references are SHA-pinned. See [published layout](published-layout.md) for
where these files sit in a Design.

## Shared Task files

Task `evaluation.yaml` owns the reward range, scoring parameters and Scope
aggregator. The EDA-specific evaluator is chosen by the Configuration.
Configuration `evaluation_policy` may hold operating-point acceptance criteria,
but must not duplicate Task parameter keys. Effective values are frozen in each
Execution. For example, a coverage Task can share the range `[0,2]`, scoring
`1 + coverage` on success and `0` on failure. Coverage targets stay in the
Configuration, and Evidence Collectors never calculate scores.

Task `definition-dependencies.yaml` lists shared indirect execution inputs.
Instance-specific indirect references live in `source-bindings.dependencies`;
extra manifests are listed explicitly in `dependency_manifests`. The trusted
closure never discovers files by directory or import scanning. Task validators
and definition-owned overlays must be registered. Dynamic Agent edits are not
definition dependencies.

Cross-Design reuse goes through `data/shared/<pack>/`: shared files are
explicit, content-pinned dependencies of each consuming Instance. CodeV-R1 uses
one Design per original question and one common execution library; hardware
categories are provenance metadata, not synthetic hardware Subdesigns. Shared
code is not an Agent-visible mount and does not imply a separate Docker image
per Design.

## Candidates, visibility and execution

### Candidate join

Each candidate ID appears exactly once in the Agent contract and once in the
source bindings. Candidate path, `required` flag and role are not repeated in
the bindings. Duplicate, missing or unknown IDs fail validation.
`scripts/instance_definition.py` compiles this join and the selected Plan into
an in-memory execution view; it does not accept inline Instance definitions or
Instance-local TSV/context files.

### Candidate paths and tree bindings

Candidate paths are exact files, or a safe nonempty directory root followed by
`/**` (for example, `repo/**`). This is the only range syntax; `*`, `?`,
character classes and intermediate `**` are not supported. Bindings pair exact
files with exact files, or `root/**` with another `root/**`. Source and
destination ranges must not duplicate or overlap.

- For a tree, `required: true` requires at least one regular file.
- An optional absent tree is skipped.
- An optional present but empty directory replaces the destination with an
  empty directory.
- Missing Task-specific build inputs are the Task validator's responsibility.

Tree bindings replace the complete destination subtree in the fresh Execution
copy, including additions and deletions; they never modify the Snapshot or the
sealed candidate. The materialization manifest records the replacement's
subtree hash and its actual files, including an explicit empty replacement.
Absolute or root paths, traversal, symbolic entries and special files are
rejected; destination symbolic links and conflicting files cannot be replaced
by a tree. Models may copy a declared public baseline into `/runfiles/repo`
with ordinary Bash and build in `/scratch`; there is no initialization hook.

### Generated execution files

The runtime generates the Workspace file `.state/candidate-map.tsv` for
validators. Each EDA worker receives `manifests/candidate-map.tsv` and
`manifests/source-bindings.yaml` through `VG_CANDIDATE_MAP` and
`VG_SOURCE_BINDINGS_PATH`. These generated files are execution projections,
never authoring inputs.

### What the model sees

The Agent's `/task` contains the registered public files and a generated
`candidate-interface.yaml`. It does not contain private bindings, destination
maps, policy, provenance, Configuration or oracle.

- Only `agent-interface.sources` grants source visibility; EDA inputs never
  imply visibility.
- Record creation copies the selected ranges to `agent/source/` and mounts only
  these public copies, read-only, never the original asset or Instance tree.
- Public source roots must not overlap in the guest filesystem.
- Links must be relative and stay wholly within their selected range; special
  files and symbolic range ancestors are rejected.
- Edits go through Bash in `/runfiles`, with `/scratch` for temporary work.
  Runtime access metadata and the hidden oracle are not mounted.

Reference-only Instances may explicitly expose baselines; they are unsuitable
for Training.

Sealing is unconditional, and candidate validation runs after the seal.
Invalid edits score 0 without running EDA.

## Plans, dependencies and completeness

Plan nodes contain `node_id`, `operation` and a registered Configuration ID.
Artifact types and incoming edges come only from the selected Configuration,
after explicit `extends` inheritance; the Plan itself declares no edges.

- An absent base dependency list means no optional edges; `[]` clears
  inherited optional edges.
- Required Artifact edges cannot be removed.
- RTL Simulation and Synthesis are independent by default; Implementation
  requires accepted Synthesis artifacts.
- Every Scope is checked for cycles, missing producers and exact
  compatibility.

See [dependency overrides](dependency-overrides.md) for the declaration format.

An unfinished Instance that cannot run yet declares `nodes: []`,
`supported_scopes: []` and `default_scope: null`. It is not runnable.

## Importing and editing definitions

Importers produce this format directly. RTL lives only in assets, with the
selected paths and hashes in source bindings; no duplicate context file or
per-Instance evaluator wrapper is needed.

After intentional edits, run `scripts/refresh_definition_references.py` with
explicit `instance.yaml` paths:

- by default it prints a reviewable `apply_patch` patch;
- `--check` only reports stale pins;
- `--apply` applies the mechanical pin updates after review.

It never edits certificates, Datasets or Records, never repins immutable
source input hashes and never runs during admission. After applying reviewed
changes, rebuild the Instance and Qualification indexes, then run real EDA,
negative and isolation Qualification before publishing a **new** certificate
or rebuilding a Dataset (see [Datasets](datasets.md#publishing-qualification-evidence)).
Existing Records and certificates remain bound to the old definition; they are
not evidence for the new one.
