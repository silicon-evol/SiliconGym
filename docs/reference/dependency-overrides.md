# Configuration and per-run EDA dependencies

Operations in one EDA Run can depend on each other. This page explains how a
Configuration declares the control dependencies of its own Operation, how those
declarations are inherited, and how an advanced caller can replace the control
graph for a single run. Mandatory Artifact edges are never optional.

## Per-Configuration declarations and inheritance

Each selected Configuration can declare the incoming **control** dependencies
of its own Operation. The downstream Operation is implicit:

```yaml
# Fields in a synthesis Configuration, including a shared parent Configuration.
operation: synthesis
dependencies:
  - upstream: rtl-simulation
    condition: success
```

Declarations follow the explicit `extends: {id, path, sha256}` chain across
Design / Subdesign / Task / Instance configurations. Nothing searches for
same-name files or guesses a parent. A child Configuration that:

- omits `dependencies` inherits its parent's list;
- supplies `dependencies` replaces the entire inherited list;
- supplies `dependencies: []` removes optional incoming control dependencies.

For example, an Instance child of the parent above may supply:

```yaml
dependencies:
  - upstream: rtl-simulation
    condition: after
```

This waits for simulation to finish but permits synthesis after a simulation
failure. Another Configuration in the **same Instance** may supply `[]` and
run independently. The dependency targets the selected upstream Operation in
the same EDA Run; it is not a dependency on another Instance or a named EDA
tool.

If the entire selected Configuration chain omits the field, that Operation has
no optional control dependencies. Authoring EvaluationPlans only select
Configurations; they do not duplicate dependency declarations. An explicit
per-run override (below) takes highest precedence and replaces the Scope's
control graph. Artifact edges are always reconstructed after control
selection. Neither `[]` nor `after` can waive Implementation's required
Synthesis artifact or exact Configuration/hash compatibility.

The final graph must fit the explicitly selected Dataset/EDA Scope. A synthesis
Configuration that requires rtl-simulation cannot run in a synthesis-only Scope
unless the caller explicitly changes its dependencies; the Runtime never
silently expands the Scope. The Registry validates default Configuration graphs
against every advertised supported Scope; advanced selections are validated
before model invocation and again when the EDA Run is requested.

For each resolved Plan validation, control edges and required artifact edges
form one effective graph, checked once for cycles. Unknown Operations,
duplicate/self edges, artifact compatibility and frozen graph bindings are
checked separately. Standalone dependency documents receive their own cycle
check when validated independently.

The effective dependencies are frozen in the run's ordinary records, with no
separate lifecycle:

- resolved Plan `configuration_dependencies`: effective Configuration lists
  and the final typed graph;
- node Configuration references: selected ID/path/SHA-256;
- Execution `resolved-configuration.yaml.dependencies`: the effective list;
- `configuration_inheritance.sources/field_sources`: exact parent/child source
  text and the source of `/dependencies`, when inherited.

The execution Configuration is checked against the frozen graph, so caller
source edits after freezing cannot change a requested run. Published dependency
changes enter the definition closure/hash; no custom selection automatically
acquires a default Qualification certificate. These declarations are trusted
configuration, not model-editable candidate content.

## Per-run overrides

Overrides apply to one call and leave the published defaults untouched.
Advanced callers may pass
`dependency_overrides={instance_id: document_or_yaml_path}` to `Gym.run` or the
Dataset convenience call. The CLI equivalent is
`run_eda_scope.sh preview|run ... --dependency-override FILE`.

```yaml
schema_version: 1
eda_scope: [rtl-simulation, synthesis, implementation]
edges:
  - upstream: rtl-simulation
    downstream: synthesis
    condition: success
```

This replaces the selected Scope's **control** edges. `after` waits for
terminal completion even on failure; `success` requires completion without a
failure kind (not a generic score==1 threshold). The Runtime reconstructs
mandatory `artifact` edges from producer/consumer contracts and independently
verifies the actual artifact identity and Configuration compatibility. A caller
cannot remove Synthesis's required netlist dependency for Implementation.

The override's Scope must equal the Dataset Scope. Unknown nodes,
duplicate/self edges, cycles (including mandatory artifact edges),
missing/ambiguous artifact producers and incompatible Configurations are
rejected. Each Operation still has one node. Overrides do not support multiple
Implementation Configurations in one graph or a general workflow language.

The original and effective typed graph are frozen, with SHA-256, into the
resolved Plan and `executions/plans/<eda-run-id>/dependency-override.yaml`.
Because freezing happens at call time, later edits to the override file do not
affect subsequent rounds. An override is explicitly a user-supplied selection,
not a new default Qualification. Repeated invocations still create new EDA
Run/Execution identities.

Blocked nodes do not dispatch EDA; each still records independent
`dependency_failure` Feedback. A qualification suite for an Instance should
check that `after` permits a downstream Operation after an upstream failure,
while `success` blocks it. Instance-specific suites are not included in this
repository.
