# Concepts

SiliconGym separates **what a task is** (definitions, frozen by hash) from
**what happened when a model tried it** (Workspaces, Records, Feedback).
This page introduces the terms used throughout the code and the other guides.

## Task definitions

| Term | Meaning | Where it lives |
|---|---|---|
| **Design** | One hardware project or source corpus, for example a CodeV-R1 problem or OpenTitan. Holds the upstream sources (`assets/`) and shared helpers. | `data/designs/<design>/` |
| **Subdesign** | A part of a Design that tasks target, such as one OpenTitan IP block. Small Designs have a single `top` Subdesign. | `.../subdesigns/<subdesign>/` |
| **Task** | A kind of work on a Subdesign, such as RTL generation or bug repair, with a shared validator, evaluator and reward policy. | `.../tasks/<task>/` |
| **Instance** | One concrete problem: the prompt and files the model sees (`agent-files/`), the hidden reference (`oracle/`), the source version and the evaluation plan. This is the unit that is sampled, scored and qualified. | `.../instances/<instance>/` |
| **Configuration** | How one EDA Operation is run for an Instance: which tool environment, runner, Evidence Collector and evaluator, with which parameters and resource limits. | `configurations/` in an Instance or a shared pack |
| **Execution pack** | Runner, collector and evaluator code shared by many Instances of one family. | `data/shared/<family>/` |
| **Tool environment** | A pinned set of tools, normally a container image identified by its image ID. | `data/shared/<family>/tool-environments/` and your deployment file |

Every Instance has a `definition_sha256` that covers all files it depends on,
including the execution pack code and the tool environment description. If any
of those bytes change, the Instance's definition changes. The **Instance
Registry** (`data/registry/instances.tsv`) lists every Instance with its
current hash; `scripts/build_instance_registry.py --check` recomputes them.

## Qualification

A **Qualification** record (certificate) is evidence that a specific Instance
definition works in a specific tool environment. The reference answer must
pass, known-bad answers must fail where the Task defines them, and the hidden
files must not be visible to the model. Certificates are stored under
`data/registry/qualifications/` and are bound to the definition hash.

When a definition changes, its certificates become **stale** and the Instance
is no longer admitted to training Datasets until it is qualified again. This is
why a zero score from a qualified Instance means the answer was wrong, not that
the task or the tools were broken.

## Datasets and batches

A **Dataset** (`data/datasets/<id>/dataset.yaml`) lists Instance IDs and their
definition hashes per split (train, test, validation). Loading a Dataset checks
that every member is current and qualified. `dataset.sample(split, batch_size,
seed)` returns a deterministic **batch**; `dataset.select(...)` uses an order
you supply, for trainers that do their own sampling.

## Running a model

| Term | Meaning |
|---|---|
| **Gym** | The entry point that runs model rounds and EDA. `Gym.run(...)` drives a command-line model inside a sandbox; `ExternalCompletionSession` accepts completions generated elsewhere, for example by an RL trainer. |
| **Request** | One call into the Gym for one batch. It has an ID and can be queried later with `load_request`. |
| **Workspace** | The per-Instance working area of a Request. |
| **Record** | One candidate answer: the exact files, sealed (made immutable) before evaluation. A Record may have a parent Record, which forms the edit history across rounds. |
| **EDA Run / Scope** | The evaluation of one sealed Record. A Scope is the ordered list of Operations to run, such as `rtl-simulation` or `synthesis`. |
| **Operation / Execution** | One EDA step and its run in the tool environment. |
| **Evidence** | Facts the collector extracts from tool output, such as pass/fail counts or area. Collectors never assign scores. |
| **Feedback** | The evaluator's score and text for an Operation and for the whole Scope. Only Feedback (and attachments you explicitly select, such as a waveform) is shown to the model in the next round; logs stay private. |
| **Trajectory** | The chain of Records, model results and Feedback for one problem. `load_trajectory(handle)` reads it back. |

All of these are written as files under the Workspaces root (default
`workspaces/`), so results can be audited and queried after the process exits.

## Failure kinds

Each scored result has a `failure_kind`:

- `null`: the answer passed.
- `candidate_failure`: the answer was wrong, did not compile, or exhausted its EDA budget after the tool started.
- `infrastructure_error`: something outside the answer failed, for example a missing image or a tool that crashed before it started.
- `dependency_failure`: an Operation did not run because an Operation it depends on failed.

A terminal `infrastructure_error` or `dependency_failure` result still has a
numeric zero score and carries a `failure_policy`:

- If the Instance has a passing Qualification for the same definition,
  Configuration and tool environment, the rule is `qualified-failure-zero` and
  `training_classification` is `model_output_noncompliant`. The reference
  answer works in exactly this environment, so the zero is attributed to the
  candidate and is used as a training reward.
- Without such proof the rule is `unverified-failure`. By default the zero is
  still consumed as a numeric zero, with a warning; set
  `VERILOGGYM_STRICT_QUALIFICATION=1` to reject it instead.

Request and transport faults, such as a lost connection before a terminal
result arrives, are not scores at all: query or recover the original request,
or retry it. See
[terminal failures in qualified setups](reference/public-api.md#terminal-failures-in-qualified-setups).

## Where to go next

- [Quick start](quickstart.md) and [examples](../examples/README.md)
- [Data pack contents](data.md)
- [Public API reference](reference/public-api.md)
- [Task authoring and file layout](reference/definition-authoring.md), [published layout](reference/published-layout.md)
