# Quick start

This guide takes a fresh Linux machine to a first scored answer, then to the
full data pack. All commands run from the root of your SiliconGym checkout.

## 1. Requirements

- Linux on x86-64 (the tool images are `linux/amd64`).
- Python 3.12 or newer.
- Docker, usable by your user (`docker run hello-world` works without sudo).
- `zstd` and GNU `tar` for restoring the full data pack.
- Disk: about 5 GB for the starter setup; about 10 GB for the full data pack and the CodeV-R1 images, plus space for the other images you use.

## 2. Install

```bash
git clone https://github.com/silicon-evol/SiliconGym
cd SiliconGym
python3 -m venv .venv && . .venv/bin/activate
python3 -m pip install -e ".[data]"
```

The `data` extra installs the `hf` command used to download the data pack.
The editable install (`-e`) from a clone is required: the framework always
runs from this checkout, task data is restored into `data/`, and results are
written to `workspaces/`. A non-editable `pip install .` stops at import with
"SiliconGym runs from a source checkout". The optional Hugging Face
`DatasetDict` bridge needs `python3 -m pip install -e ".[hf]"`.

## 3. The scripted path

```bash
examples/quickstart.sh
```

It performs steps 4 to 6 for the starter subset, including creating the
deployment file. Read on for what each step does.

## 4. Restore data

The [data pack](data.md) lives on Hugging Face. Code and data are versioned
together, so pin the data revision that matches your code: `v0.1.0` for code
tag `v0.1.0` (see the [changelog](../CHANGELOG.md)). The starter subset has 32
CodeV-R1 problems, is under 1 MB and contains its own `restore.py`:

```bash
hf download silicon-evol/SiliconGym-Data --repo-type dataset --revision v0.1.0 \
  --include "starter/*" --local-dir .silicongym-data
python3 .silicongym-data/starter/restore.py .silicongym-data/starter .
```

The full pack (all families, about 130 MB to download, 1.7 GB restored) restores the same way:

```bash
hf download silicon-evol/SiliconGym-Data --repo-type dataset --revision v0.1.0 \
  --local-dir .silicongym-data
python3 .silicongym-data/restore.py .silicongym-data .
python3 scripts/build_instance_registry.py --check
python3 scripts/build_qualification_registry.py --check
```

`hf download` takes one pattern per `--include`; do not add further patterns
as bare arguments, which `hf` treats as file names. `restore.py` extracts the
pack's archives into `data/` (keeping permissions and symbolic links), never
overwrites an existing file, and verifies every file against the pack's
`MANIFEST.tsv`. To replace the starter subset with the full pack, first remove
the restored data: `rm -rf data/designs/* data/shared data/registry/* data/datasets/*`.
These globs leave the hidden `.gitkeep` files in place.

## 5. Pull the tool images

Each tool environment is a pinned image. The starter problems need one:

```bash
docker pull ghcr.io/silicon-evol/silicongym-codev-r1:iverilog13
```

[Tool environments](environments.md) lists the images for the other families
and explains the deployment file that maps environments to images. `Gym()`
reads `config/environment-deployments.yaml` and has no fallback, so create it
from the example once:

```bash
[ -f config/environment-deployments.yaml ] ||
  cp config/examples/environment-deployments.open.yaml config/environment-deployments.yaml
```

The example file [`config/examples/environment-deployments.open.yaml`](../config/examples/environment-deployments.open.yaml)
is for Docker's containerd image store, the default for new Docker Engine 29
installs. With the classic image store, copy
`config/examples/environment-deployments.open.classic.yaml` instead; the
quickstart script picks the right one. See
[image stores](environments.md#image-stores) for how to tell them apart. The
examples also fall back to the example file when
`config/environment-deployments.yaml` is missing.

## 6. Run the examples

```bash
python3 examples/00_browse_dataset.py      # Dataset, a sample batch and what the model sees; no Docker
python3 examples/01_score_answers.py       # score a correct and a broken answer
python3 examples/02_feedback_rounds.py     # two rounds: broken answer, Feedback, fix
```

To score your own model, serve it with any OpenAI-compatible server and run:

```bash
python3 examples/03_openai_compatible.py --base-url http://localhost:8000/v1 --model <name>
```

See [examples/README.md](../examples/README.md) for what each script shows.

## 7. Where results go

Each example writes its Requests, Records and Feedback under
`workspaces/examples/<example>-<timestamp>/`. They are plain YAML/JSON files
and can be read back with `load_request` and `load_trajectory`
([API reference](reference/public-api.md)). Sealed Records are read-only, so
make them writable before deleting a run you no longer need:
`chmod -R u+w workspaces/examples && rm -rf workspaces/examples`.

## Troubleshooting

| Symptom | Cause and fix |
|---|---|
| `Dataset not found` | The data pack is not restored into `data/`; run step 4. |
| `SiliconGym runs from a source checkout` on import | SiliconGym was installed without `-e`. In a clone, run `python3 -m pip install -e ".[data]"` (step 2). |
| Error mentioning an image ID or `image_reference` | The image is not pulled, or a locally rebuilt image has a different ID. Pull the published image (step 5). |
| Image ID mismatch although the published image is pulled | Docker uses the classic image store, which reports a different image ID than the containerd store the example file pins. Use `config/examples/environment-deployments.open.classic.yaml` as `config/environment-deployments.yaml` ([image stores](environments.md#image-stores)). |
| `permission denied` from Docker | Add your user to the `docker` group or use rootless Docker. |
| `restore.py` refuses to overwrite an existing file | `data/` already holds other data; see the note in step 4. |
| A Dataset reports stale or unqualified members | The task definitions in `data/` do not match the Qualification records, usually because files under `data/` or the framework code were edited. Restore a clean data pack and code version. |
