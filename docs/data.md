# Data pack

The task data is distributed separately from the code as the
[SiliconGym data pack](https://huggingface.co/datasets/silicon-evol/SiliconGym-Data)
and restored into `data/` of a code checkout (see [Quick start](quickstart.md)).
Code and data are versioned together: task definitions are bound by hash to
the execution code, so each code release names the data pack revision it was
qualified with. The first release is code tag `v0.1.0` with data pack revision
`v0.1.0`; pass `--revision v0.1.0` to `hf download` (see the
[changelog](../CHANGELOG.md)).

## Contents

| Family | Instances | Task | Tools | Upstream |
|---|---:|---|---|---|
| CodeV-R1 | 3,133 | RTL generation from a specification; scored by equivalence with the reference design | Icarus Verilog | [CodeV-R1](https://github.com/IPRC-DIP/CodeV-R1), dataset revision `9ab06ff5` |
| ChipSeek | 8,653 | RTL generation scored on function plus area/delay/power against the reference (PPA) | Icarus Verilog, Yosys, OpenROAD, NanGate45 | [ChipSeek](https://github.com/rong-hash/chipseek) commit `61e33440` |
| OpenTitan | 6 | Complete or repair RTL of OpenTitan IP blocks (AES, ASCON, KMAC, primitives), checked by the upstream pre-DV testbenches | Verilator, FuseSoC | OpenTitan via ICLAD26 problems `30281610` |
| async_fifo | 5 | Waveform-guided debugging of an asynchronous FIFO | Icarus Verilog | ICLAD26 problems |
| NVDLA | 1 | RTL simulation with a trace check of an NVDLA block | Verilator | ICLAD26 problems |
| VeriThoughts | 5 | RTL generation checked by formal equivalence | Yosys | VeriThoughts |
| CorrectBench (HDLBits) | 5 | Testbench generation | Icarus Verilog | AutoBench/CorrectBench |
| EDAFlowQA | 5 | Answer questions about EDA flow reports | none (report analysis) | EDAFlowQA |

**Datasets** (`data/datasets/`):

- `codev-r1-starter`: 24 train and 8 validation CodeV-R1 problems, used by the quick start;
- `codev-r1-official`: the full official CodeV-R1 split, 3,033 train and 100 validation problems;
- `chipseek-rl`: 8,651 ChipSeek problems, 8,451 train and 200 validation; the
  two upstream problems whose gold answer fails the open tool chain are not
  members (see `data/datasets/chipseek-rl/README.md` in the pack);
- `opentitan-training-rtl-simulation`: OpenTitan IP tasks, 1 train and 1 test.

Relative Dataset paths given to `VerilogGymDataset` are resolved against the
repository root, not the current directory.

Build your own Datasets from the Registry with `scripts/build_dataset.py`
([guide](reference/datasets.md)).

## Layout after restore

```text
data/designs/<design>/...           task definitions, upstream sources, hidden oracles
data/shared/<family>/...            execution packs: runner, Evidence collector, evaluator, tool recipes
data/registry/instances.tsv         Instance Registry (one row per Instance and its definition hash)
data/registry/definitions/*.tsv     the exact file closure of each Instance
data/registry/qualifications/...    Qualification records, audits and the admission index
data/datasets/<id>/dataset.yaml     resolved Datasets
```

See [published layout](reference/published-layout.md) for the directory
structure of a Design and [concepts](concepts.md) for the terms.

## Integrity checks

```bash
python3 scripts/build_instance_registry.py --check        # every definition hash
python3 scripts/build_qualification_registry.py --check   # every Qualification record
python3 scripts/build_dataset.py audit-qualifications     # every record and its references
python3 scripts/build_dataset.py validate data/datasets/codev-r1-starter/dataset.yaml
```

If you edit anything under `data/` (or the framework code bound into a
definition), the affected Instances' hashes change and their Qualification
records become stale. That is by design: re-run Qualification before using
changed Instances for training.

## Hidden files

Each Instance separates what the model may see (`agent-files/`, declared
sources) from hidden oracle material (reference designs, testbenches,
reference PPA). The Gym never mounts hidden files into a model sandbox, and
Qualification records include an audit of the model's view. If you train on
this data, keep the hidden files out of your training inputs as well.

## Licenses

The data pack mixes original SiliconGym material (MIT) with third-party
datasets and design sources that keep their own licenses, for example
CC-BY-SA-4.0 for the CodeV-R1 dataset metadata and Apache-2.0 for ChipSeek and
OpenTitan. The data pack's `LICENSES.md` lists every family. Only open-source
tools are used; no commercial EDA scripts, configurations, images or results
are included.
