# Documentation

## Getting started

- [Quick start](quickstart.md): install, restore the data, pull images, run the examples.
- [Concepts](concepts.md): the terms used everywhere else.
- [Data pack](data.md): task families, Datasets, layout and integrity checks.
- [Tool environments](environments.md): container images and the deployment file.
- [Examples](../examples/README.md): runnable scripts.

## Reference

| Guide | Covers |
|---|---|
| [Public API](reference/public-api.md) | `VerilogGymDataset`, `Gym`, `ExternalCompletionSession`, request and trajectory readers, storage limits, remote submissions |
| [Datasets](reference/datasets.md) | Building, validating and sampling Datasets; admission rules |
| [Executions](reference/executions.md) | EDA Scopes, Configurations, scheduling, recovery, resource budgets |
| [Evidence](reference/evidence.md) | What collectors record, evaluator ownership, retention |
| [Records](reference/records.md) | Candidate editing, sealing, branches and stored files |
| [Feedback packages](reference/feedback-packages.md) | Multi-file Feedback and waveform attachments |
| [Dependency overrides](reference/dependency-overrides.md) | Advanced control dependencies between Operations |
| [Formal verification tasks](reference/formal-verification.md) | Equivalence-checking task semantics |
| [Published layout](reference/published-layout.md) | Directory structure of the data pack |
| [Definition authoring](reference/definition-authoring.md) | Writing new Designs, Tasks and Instances |
| [Protocol schemas](../protocol/schemas/README.md) | JSON schemas for every document |
| [Split-host deployment](deployment.md) | Trainer and EDA tools on different machines |

## For maintainers

- [Runtime architecture](maintainers/architecture.md): module ownership inside `scripts/` (imported as `veriloggym._runtime`) and `veriloggym/`.
- [Release process](maintainers/release.md): how the public tree is checked and exported.
- [Contributing](../CONTRIBUTING.md).
