# Execution Evidence

Every Execution publishes a normalized Evidence bundle that records what the
EDA tools did, separately from how a Task scores it. This page covers the
bundle layout, the optional Evidence Collector phase and how candidate diffs
relate to Evidence. Commands run from the repository root.

## Normalized Execution Evidence

Each Execution publishes and validates this bundle:

```text
evidence/
├── identity.yaml
├── stages.tsv
├── observations.tsv
├── diagnostics.jsonl
└── artifacts.yaml
```

Validate the complete bundle, including cross-file references, with:

```bash
scripts/validate_protocol_schema.py evidence-bundle EXECUTION_EVIDENCE_DIR
```

ASCON, AES, KMAC and bounded PRIM production Executions emit Identity, Stage,
Observation and Diagnostic data directly. AES, KMAC and PRIM use one
Design-level multi-case FuseSoC/Verilator collector behind Task-owned evaluator
entry points and case profiles; ASCON also owns its Synthesis collector.

Public metric, unit and retention definitions live under
[`protocol/catalogs/`](../../protocol/catalogs/README.md). Unregistered common
names fail validation; advanced extensions use the governed tool/task/user
namespaces documented there. New production Evidence Collectors should emit
normalized Identity, Observation and Diagnostic data directly and keep Task
verdict semantics outside the shared runner.

## Evidence Collector phase

A static Configuration may name an optional exact `evidence_collector`. The
worker then runs:

```text
Task runner -> Evidence Collector -> Task evaluator
```

The Evidence Collector extracts native EDA facts, maps tool semantics,
classifies missing values, preserves raw versus normalized values and
provenance, and may add report-derived fixed dimensions. It cannot change the
worker-owned Evidence Identity or the runner-owned `stages.tsv`. Once it
publishes the shared Evidence planes, the Task evaluator must treat them as
read-only. Collector stdout/stderr and exit code are retained as
`logs/evidence-collector*.log` and `exit-codes/evidence-collector.exit-code`;
a Collector failure is an infrastructure error. Without the hook, the Task
evaluator runs directly after the runner and also performs the Collector's
role (combined-evaluator compatibility path).

Every Observation row has optional `max`, `target` and `target_relation`
columns. An Evidence Collector may publish a natural maximum and copy a manual
target from the resolved Configuration, but it never computes a score. The
worker verifies that copied target metadata exactly matches the Configuration.

## Candidate changes

Parent/child candidate changes do not enter Execution Evidence, and no separate
Record Evidence bundle is created. The Record's candidate directory
(`candidate/candidate-tree.tsv`, `candidate/candidate-diff.tsv`,
`candidate/candidate.diff`), the parent identity and the candidate hashes are
the sole trajectory source.

The high-level Boolean `feedback_options.include_candidate_diff` defaults to
false. When true, the Runtime appends the full diff once to the terminal Scope
`text`, which flows unchanged to the Batch and to the next round's sanitized
Feedback. Root Records report not-applicable; missing or non-regular diff files
report unavailable. Scope metadata records availability and the source SHA; it
does not substitute a reference for the text. This option does not change
scores or failure kinds and does not duplicate the diff in Operation Feedback
or Evidence. Complete invalid-entry changes can be derived on demand from the
two state manifests without persisting another diff.
