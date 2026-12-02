# Datasets

This page covers how Datasets are built from the Instance Registry, how they
are validated and inspected, which admission rules apply, and how
Qualification evidence is published. Commands run from the repository root
with the [data pack](../data.md) restored into `data/`.

## Dataset files

A resolved Dataset document is stored at:

```text
data/datasets/<dataset-id>/dataset.yaml
```

Every entry contains only `id + definition_sha256`. The resolved YAML always
records the effective `usage`.

## Automatic construction

Build a local OpenTitan RTL Simulation Dataset with:

```bash
scripts/build_dataset.py automatic opentitan-reference-qualification-rtl-simulation \
  --usage qualification \
  --type rtl-generation \
  --design opentitan \
  --eda-scope rtl-simulation \
  --train-count 2 --test-count 1 --validation-count 1 \
  --seed 42
```

- `--usage` defaults to `training`. Use `--usage qualification` explicitly
  for executable-only qualification Datasets; their ID must contain
  `qualification` as one of its hyphen-separated tokens.
- `--type` may be repeated; Types are an OR union.
- `--design` is an optional Design allowlist that narrows the Type union
  without using Instance Type as a Design tag. It takes several names
  (`--design opentitan async_fifo`) and may be repeated
  (`--design opentitan --design async_fifo`). Omit it to consider all
  registered Designs. It is an allowlist, not a quota: a selected Design need
  not contribute an Instance to the final split.
- Train and Test are required; Validation is optional. `--train-only` writes
  a Train-only Dataset (`split_mode: train-only`) that makes no held-out
  evaluation claim.

The builder excludes incomplete or Scope-incompatible Instances, assigns
complete `(Design, Subdesign)` groups to one split using a SHA-256-derived
deterministic seed order, and only then samples the requested number of
entries.

## Split modes and upstream splits

Manual Datasets can set `split_mode: train-validation` (exactly Train and
Validation) or `split_mode: train-only`. Without `split_mode`, Train and Test
are required. These modes do not relax Subdesign disjointness.

`split_policy: upstream-defined` reproduces an upstream dataset without
repartitioning it. It requires `mode: manual`, a null seed, and an embedded
`upstream_split` manifest with:

- source and revision facts;
- ordered source row IDs for every split;
- the source file SHA-256;
- the names of the matching provenance identity, index and hash fields.

The validator checks each entry against its pinned Instance provenance at that
exact source row index. This policy allows Subdesign overlap, but never
Instance overlap, stale definitions, missing rows, reordered source membership
or unqualified entries. Entries are still only `id + definition_sha256`. The
manifest is supplied by a trusted corpus importer; it is not an automatic
assertion of upstream authenticity.

Corpus-specific importers are supplied separately. They must verify the
original source membership and report missing or unqualified members. An
importer must not silently filter an official split or reduce its declared
counts to make a Dataset pass validation.

## Validation

The common validator checks the resolved YAML shape, canonical EDA Scope,
declared counts and exact Instance overlap. The Dataset builder additionally
resolves the current Registry and EvaluationPlan to check:

- definition hashes;
- Type and Design membership;
- `complete=true` and exact `supported_scopes`;
- Qualification facets;
- Subdesign-disjoint splits, or the upstream provenance binding above.

Static completeness does not by itself assert that an EDA run passed or that
Agent inputs are leak-free.

Loading a Dataset parses and hashes the same source bytes before admission,
so an atomic replacement during admission cannot bind the admitted document to
a different file's hash. Later reads and exports recheck the current source; a
changed file is not trusted because the Dataset was admitted earlier.

Workspace creation validates the Registry index structure and recomputes the
**selected Instance's full definition closure** against its saved manifest and
index entry. It does not rebuild unrelated definitions for each sample. Changed
selected files are reported as `added/removed/changed`; missing, symbolic,
stale or conflicting identities are rejected. Full-corpus auditing is
`scripts/build_instance_registry.py --check`, not a per-Workspace step.

Read-only validation:

```bash
scripts/build_dataset.py validate data/datasets/<dataset-id>/dataset.yaml
```

## Read-only inspection

`inspect` applies the same Registry admission checks without constructing a
Dataset or running EDA. Output is YAML on stdout; no report, index or
certificate is written:

```bash
python3 scripts/build_dataset.py inspect --design opentitan --eda-scope rtl-simulation
python3 scripts/build_dataset.py inspect --design opentitan --status rejected
python3 scripts/build_dataset.py inspect --instance <instance-id> --details
python3 scripts/build_dataset.py inspect --dataset data/datasets/<dataset-id>/dataset.yaml
```

Catalog queries:

- default to `usage=training` and each Instance's default Scope;
- `--eda-scope` selects the Scope **to check**, so unsupported Instances stay
  visible with a rejection reason;
- `--design` (several names), `--type` (OR union) and
  `--status admitted|rejected` narrow the display;
- `--details` expands the selected default Configuration references and the
  matching-scope certificates, including their definition match, individual
  facets, environment bindings and evidence. Stale certificates are labeled
  and never combined into a new proof. A detail query reuses the certificates
  verified for that member's admission rather than reading them again; a
  subsequent query rechecks the files and their suite and audit references.

Dataset inspection (`--dataset`) uses the file's own membership, usage and
Scope; combining it with catalog policy or selection flags is rejected. It
visits every member in split and index order and returns `dataset_valid`,
document-level `errors`, and each member's `status` and `reason`. A display
filter cannot make an invalid Dataset valid.

Exit codes:

- invalid YAML shapes or malformed index metadata stop with exit code 2;
- certificate faults reject the affected members; `--details` also exits 2
  if it cannot verify a requested certificate;
- a successful inspection exits 0 even when members are rejected. Use
  `validate` when a failing Dataset must produce a failing exit code.

Inspection checks registered-default admission. It does **not** check
installed Docker images or custom runtime overrides. Full source-closure
auditing is `build_instance_registry.py --check` (plus selected-closure
verification at Workspace creation). Queries do not requalify definitions or
repair indices. A missing data pack or qualification index produces a
preparation hint; nothing is installed and no empty registry is created.

### Python

Python callers can reuse one loaded Registry across queries:

```python
from veriloggym.dataset_registry import DatasetRegistry

registry = DatasetRegistry()
view = registry.inspect(designs=["opentitan"], eda_scope=["rtl-simulation"])
```

Registry construction reads index metadata only. Dataset validation, ordered
selection and catalog inspection verify the certificates for the selected
Instance and Scope, including their content, identity, SHA-256, suite and
audit references. Every use rechecks evidence, so replacing a previously read
certificate cannot retain admission. An unrelated certificate file does not
block a selected Dataset; malformed index metadata still fails immediately.

Automatic construction verifies each candidate once and keeps the decision and
rejection reason for that build. The final pass checks document structure,
counts and Subdesign split ownership without repeating proof reads. A later
build or an independent validation verifies evidence again. Malformed
definitions or proofs abort construction even if other eligible candidates
exist.

## Auditing Qualifications

To verify **every** indexed certificate and its references:

```bash
python3 scripts/build_dataset.py audit-qualifications
```

This read-only command reports the number of certificates and Instance/Scope
pairs checked, and exits 2 on an invalid certificate or an inconsistent index.
It does not publish or repair evidence. A stale or failed certificate that is
consistently indexed is still a valid record, but cannot grant admission.

## Manual and semi-automatic Datasets

`manual` validates and canonically writes a user-authored file with
`mode: manual`; `semi-automatic` does the same for an edited automatic file.
Neither mode weakens the core safety checks:

- `usage: qualification` requires `executable=passed`;
- `usage: training` additionally requires `oracle_isolation=passed` and
  `agent_visibility=passed` from one exact, non-stale Qualification result.

Rebuild the admission index with `scripts/build_qualification_registry.py`
after publishing a certificate. The writer and the Dataset reader share
certificate validation and stale-reference rules. The writer requires the
complete Instance Registry header and rejects duplicate IDs, malformed rows
and invalid hashes through the standard parser.

## Publishing Qualification evidence

Qualification results are derived from terminal Records, not authored as
unsupported claims. A typical publication supplies one passing reference
Record, one or more expected negative Records, the exact suite file and
version, and any Agent-view and oracle audit reports:

```bash
scripts/publish_qualification.py <qualification-id> <reference-record-dir> \
  --suite-id <suite-id> --suite-version <version> --suite-path <suite-file> \
  --negative <case-id> candidate_failure <negative-record-dir>
scripts/build_qualification_registry.py
scripts/build_qualification_registry.py --check
```

`scripts/audit_agent_view.py <instance-id>` writes a readable mount-level
report. For RTL generation it deterministically fails `agent_visibility` when
a source mount contains any candidate destination or uses
`purpose=candidate_baseline`. A static report does not claim runtime oracle
isolation or semantic review unless those explicit audit steps were performed.

For a publishable Training audit, `--probe-runtime-isolation` creates a
temporary Workspace and Record and runs the same bubblewrap executor used for
model editing. The report then contains concrete positive probes for the
declared Agent inputs, and negative probes for the hidden oracle, the
evaluator, undeclared Design source, another Record and host reference RTL.
`--runtime-isolation-verified` instead records an operator assertion without
probes; it is kept for compatibility and should not be used for Training
Qualifications. The two flags are mutually exclusive.

Qualification harnesses, reference and fault candidates, and EDA deployment
settings for a Design are not part of the framework scripts; they come with
that Design's data. Run the Design's suite against the exact definition, then
publish its terminal evidence with `publish_qualification.py` and rebuild the
admission index as shown above. A known-good reference run establishes
harness behaviour, not model capability.
