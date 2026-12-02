# Examples

Run every example from the repository root after restoring data
([quick start](../docs/quickstart.md)). `00` only reads and writes nothing;
`01` to `03` write their Requests, Records and Feedback under
`workspaces/examples/<example>-<timestamp>/` and print where.

| Script | Shows | Needs |
|---|---|---|
| [`00_browse_dataset.py`](00_browse_dataset.py) | Load a Dataset, its splits, a deterministic sample and the files a model sees | Python only |
| [`01_score_answers.py`](01_score_answers.py) | Submit a correct and a deliberately broken answer to one problem; print score and Feedback | Docker, CodeV-R1 image |
| [`02_feedback_rounds.py`](02_feedback_rounds.py) | Two rounds on one problem: a broken answer, its Feedback, then a fix recorded as a child Record; read the trajectory back | Docker, CodeV-R1 image |
| [`03_openai_compatible.py`](03_openai_compatible.py) | Sample a batch, query any OpenAI-compatible server (vLLM, SGLang, hosted APIs), evaluate every completion in parallel | Docker, a model endpoint |
| [`quickstart.sh`](quickstart.sh) | Download the starter data, create `config/environment-deployments.yaml` if missing, pull the image, run 00 and 01 | Docker, `hf` CLI |

Common options: `--dataset PATH` (default: the CodeV-R1 starter Dataset),
`--split`, `--seed N` for sampling, and `--deployment PATH` to use a specific
deployment file (default: `config/environment-deployments.yaml`, else
`config/examples/environment-deployments.open.yaml`). `--instance ID` and
`--sample` (draw a random problem instead of the fixed demo problem) apply to
`01` and `02` only.

`01` and `02` read the reference answer from the problem's hidden oracle so
they can run without a model. That is for demonstration only: a model never
sees hidden files, and your own training code should not read them either.
Both build answers in the CodeV-R1 format (`response.txt` with a ```` ```verilog ````
block inside `<answer>`) and use the CodeV-R1 hidden-oracle layout, so their
`--dataset` must be a CodeV-R1 Dataset such as `codev-r1-starter` or
`codev-r1-official`.

`03` is the pattern an RL trainer uses: the trainer samples and generates,
then hands each completion to `ExternalCompletionSession.evaluate`, which
returns `score`, `failure_kind` and Feedback `text`. `failure_kind` is `null`
(passed), `candidate_failure` (wrong answer, compile error, or budget
exhausted after the tool started), `infrastructure_error` or
`dependency_failure`. A terminal infrastructure or dependency zero on an
Instance with a passing Qualification for the same definition, Configuration
and environment carries `failure_policy.rule = qualified-failure-zero` and
`training_classification = model_output_noncompliant`: the reference works in
exactly this environment, so the zero counts against the candidate and is a
valid training reward. Without that proof the rule is `unverified-failure`;
by default it is still used as a numeric zero with a warning, and
`VERILOGGYM_STRICT_QUALIFICATION=1` rejects it instead. A request or transport
fault (no terminal result, for example a lost connection) is not a score:
query or recover the request, or retry it. See
[failure kinds](../docs/concepts.md#failure-kinds).
