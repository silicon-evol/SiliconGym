# SiliconGym

SiliconGym is an environment for training and evaluating language models on
hardware design. A model receives a design task, writes RTL, and SiliconGym
checks the answer with real EDA tools in pinned containers and returns a score
and Feedback text. Multi-round attempts are stored as auditable trajectories.

- **Dataset-like API**: load a Dataset, sample a deterministic batch, and feed the problems to your model.
- **Real EDA scoring**: simulation, equivalence checking and synthesis with open-source tools (Icarus Verilog, Yosys, OpenROAD, Verilator) in fixed images.
- **Qualified tasks**: every task in the public data has a Qualification record showing that its reference answer passes in exactly that tool environment, so a zero score means a wrong answer, not a broken task.
- **Trainer integration**: an RL trainer can submit completions it generated itself and get one result per completion. A relay supports running the trainer and the EDA tools on different machines.

## Quick start

You need Linux (x86-64), Python 3.12 or newer, Docker, and about 5 GB of disk for the starter setup.

```bash
git clone https://github.com/silicon-evol/SiliconGym
cd SiliconGym
python3 -m venv .venv && . .venv/bin/activate
python3 -m pip install -e ".[data]"
examples/quickstart.sh
```

SiliconGym runs from a source checkout: install it in editable mode (`-e`)
from a clone as above. A non-editable `pip install .` stops at import with an
error, because the runtime, schemas and task data are read from the checkout.

`quickstart.sh` downloads a 32-problem starter subset of the data pack, pulls
the one container image it needs, creates `config/environment-deployments.yaml`
if it does not exist, and runs the first two examples. The second
example submits a correct and a broken answer to a CodeV-R1 problem and prints:

```text
== reference answer: score 1
  "feedback": "[rtl-simulation]\nCodeV-R1 native reference comparison passed. ..."
== broken answer: score 0
  "feedback": "[rtl-simulation]\nCodeV-R1 native reference comparison failed. ..."
```

Step-by-step instructions, including the full data pack, are in
[docs/quickstart.md](docs/quickstart.md).

## Use it from Python

```python
import json

from veriloggym import ExternalCompletionSession, Gym, VerilogGymDataset

dataset = VerilogGymDataset("data/datasets/codev-r1-starter/dataset.yaml")
batch = dataset.sample(split="train", batch_size=4, seed=0)

session = ExternalCompletionSession(
    gym=Gym(), batch=batch, adapter_id="my-model", model_identity={"name": "my-model"},
    max_rounds=1, candidates_per_round=1, completion_mode="independent")
try:
    for item in session.export_inputs()["items"]:       # only the files a model may see
        files = {f["path"]: f["content"] for f in item["files"]}
        prompt = json.loads(files["/task/prompt.json"])  # chat messages
        response = my_model(prompt)                      # your generation code, returns text
        key = f"item{item['item_index']}"
        result = session.evaluate(
            submission_id=key, item_index=item["item_index"], round_index=0,
            generation_index=1, group_id=key, files={"response.txt": response},
            prompt=prompt, response=response, model_started_at=None,
            model_finished_at=None, model_elapsed_seconds=None,
            sample_id=key, generation_id=key)
        print(item["instance_id"], result["score"], result["failure_kind"], result["text"])
    session.finish_context()
finally:
    session.close()
```

`Gym()` reads the deployment file `config/environment-deployments.yaml`, which
the quick start creates. Relative Dataset paths are resolved against the
repository root. The import name is `veriloggym` (the project's earlier name);
the distribution is `silicongym`. Complete, runnable versions, including
model timing and several samples per problem, are in
[examples/](examples/README.md) (see `03_openai_compatible.py`).

## Data

Task data is distributed separately as the
[SiliconGym data pack](https://huggingface.co/datasets/silicon-evol/SiliconGym-Data)
on Hugging Face and restored into `data/` of this checkout. It contains task
definitions, the execution packs that score them, the Instance Registry,
Qualification records and ready-made Datasets: CodeV-R1 RTL generation,
ChipSeek RTL generation with area/delay (PPA) scoring, OpenTitan IP tasks and
several smaller families. See [docs/data.md](docs/data.md).

Code and data are versioned together: code tag `v0.1.0` pairs with data pack
revision `v0.1.0` ([changelog](CHANGELOG.md)).

Only open-source EDA tools are used and supported in this release.

## Documentation

| Start here | |
|---|---|
| [Quick start](docs/quickstart.md) | Install, restore data, pull images, run the examples |
| [Concepts](docs/concepts.md) | Design, Instance, Configuration, Qualification, Dataset, Record, Feedback |
| [Data](docs/data.md) | What is in the data pack and how to restore it |
| [Tool environments](docs/environments.md) | Container images and the deployment file |
| [Examples](examples/README.md) | Runnable scripts, from browsing a Dataset to scoring a served model |
| [All documentation](docs/README.md) | Reference guides for the API, Datasets, EDA execution, Feedback and task authoring |

## Repository layout

| Path | Contents |
|---|---|
| `veriloggym/` | Public Python API: Datasets, Gym, completion sessions, Feedback and trajectory readers |
| `scripts/` | Command-line tools and the runtime modules (imported as `veriloggym._runtime`): EDA scheduler, Registry and Dataset builders ([architecture](docs/maintainers/architecture.md)) |
| `protocol/` | JSON schemas and the metric, unit and retention catalogs |
| `config/` | Deployment configuration; [`config/examples/`](config/examples/) has a ready-made file for the open tool images |
| `examples/` | Runnable examples |
| `docs/` | Documentation |
| `tests/` | Unit tests that run without task data or EDA tools |
| `data/` | Empty in Git; the data pack is restored here |

## Contributing

See [CONTRIBUTING.md](CONTRIBUTING.md). Run the tests with
`python3 -m unittest discover -s tests -t .`.

## License

SiliconGym code is [MIT licensed](LICENSE). The data pack mixes original
material with third-party datasets and design sources that keep their own
licenses; see [THIRD_PARTY_NOTICES.md](THIRD_PARTY_NOTICES.md) and the data
pack's `LICENSES.md`.
