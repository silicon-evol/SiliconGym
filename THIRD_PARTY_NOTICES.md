# Third-party notices

Original SiliconGym code is licensed under the root [MIT License](LICENSE).
That grant does not relicense third-party code, datasets, design assets, EDA
software, PDKs, model weights or trademarks.

## This repository

This repository contains only SiliconGym's own framework code, schemas,
documentation, examples and tests. It vendors no third-party source code
([vendor manifest](release/vendor-manifest.json)). Python dependencies
(PyYAML, jsonschema, referencing, rfc3339-validator, rfc3986-validator, and
optionally `datasets` and `huggingface_hub`) are installed separately under
their own licenses.

## Data pack

Task definitions, execution packs, upstream design sources, reference answers
and Qualification records are distributed separately in the
[SiliconGym data pack](https://huggingface.co/datasets/silicon-evol/SiliconGym-Data).
Each task family keeps the license of its upstream source, for example:

- CodeV-R1 dataset metadata: CC-BY-SA-4.0; the copied CodeV verifier: Apache-2.0;
- ChipSeek: Apache-2.0;
- OpenTitan: Apache-2.0; NVDLA: NVIDIA Open NVDLA License; async_fifo: MIT;
- CorrectBench: MIT; EDAFlowQA: Apache-2.0; VeriThoughts: MIT.

The data pack's `LICENSES.md` is the authoritative list.

## Tool images

The published tool images contain only open-source EDA software (for example
Icarus Verilog under GPL, Yosys under ISC, OpenROAD and Verilator under their
respective licenses) and the NanGate45 and ASAP7 open cell libraries. Those
licenses apply to the binaries in the images; sources are available from the
upstream projects named in each image recipe. No commercial EDA software,
license configuration or result is distributed with SiliconGym.
