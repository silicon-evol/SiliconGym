# Tool environments

Every EDA Operation runs in a **tool environment**: a fixed set of tools,
normally a container image. Instances name the environment they need by a
logical ID and the image ID it was qualified with. Your **deployment file**
tells SiliconGym how to run each logical environment on your machine.

## Published images

All public task families use open-source tools only. The images are published
on the GitHub Container Registry. Pull the ones for the families you use:

| Image | Used by | Tools |
|---|---|---|
| `ghcr.io/silicon-evol/silicongym-codev-r1:iverilog13` | CodeV-R1 (3,115 problems, including the starter subset) | Icarus Verilog 13, Python 3.12, CodeV equivalence checker dependencies |
| `ghcr.io/silicon-evol/silicongym-codev-r1:iverilog12` | CodeV-R1 (18 problems whose reference needs Icarus 12) | Icarus Verilog 12, Python 3.12 |
| `ghcr.io/silicon-evol/silicongym-chipseek:open` | ChipSeek | Icarus Verilog 12 and 11, Yosys, OpenROAD, NanGate45 |
| `ghcr.io/silicon-evol/silicongym-iclad-dev:3028161` | OpenTitan IP tasks, NVDLA | Verilator, FuseSoC, sv2v, Yosys, OpenSTA |
| `ghcr.io/silicon-evol/silicongym-orfs-asap7:fakeram` | VeriThoughts (formal equivalence) | Yosys and OpenROAD from OpenROAD-flow-scripts, ASAP7 |

A few small families run tools installed on the host instead of in a container
(`kind: local`): async_fifo and the CorrectBench problems need Icarus Verilog 12.0
(on Ubuntu 24.04, `sudo apt install iverilog`), and EDAFlowQA needs Python 3.10 or newer.

```bash
docker pull ghcr.io/silicon-evol/silicongym-codev-r1:iverilog13
docker image inspect -f '{{.Id}}' ghcr.io/silicon-evol/silicongym-codev-r1:iverilog13
```

The printed ID must equal the `image_id` in the deployment file. Pulling a
published image keeps its ID, so the Qualification records apply to your runs.
Rebuilding an image from its Dockerfile is possible (the recipes are in the
execution packs, for example `data/shared/codev_r1/tools/environment/`), but a
rebuild gets a new ID and is not covered by the existing Qualification records.

### Image stores

Docker reports a different image ID for the same pulled image depending on its
image store. The example deployment
`config/examples/environment-deployments.open.yaml` is for the containerd
image store, the default for new Docker Engine 29 installs;
`docker info -f '{{.DriverStatus}}'` then shows `io.containerd.snapshotter.v1`.
For the classic image store use
`config/examples/environment-deployments.open.classic.yaml`, which pins each
image's configuration digest and binds it to the published manifest through
`image_manifest_path`. `examples/quickstart.sh` picks the right file.

The images contain only open-source software. Their licenses (for example GPL
for Icarus Verilog, ISC for Yosys, BSD for OpenROAD) apply to the binaries; the
sources are available from the upstream projects named in each Dockerfile.

## The deployment file

`Gym()` reads `config/environment-deployments.yaml` and has no fallback; pass
`deployment_path=` to use another file. The examples fall back to
[`config/examples/environment-deployments.open.yaml`](../config/examples/environment-deployments.open.yaml)
when it is missing. Copy the example for your [image store](#image-stores)
and extend it for the families you use:

```bash
cp config/examples/environment-deployments.open.yaml config/environment-deployments.yaml
# classic image store:
# cp config/examples/environment-deployments.open.classic.yaml config/environment-deployments.yaml
```

Each entry maps one logical environment:

```yaml
tool_environments:
  - id: codev-r1-native-iverilog          # the ID named by the Configurations
    sha256: 5e4dd99d...                   # the qualified image ID (hex part)
    provider_id: local-container
    kind: container
    execution_platform: linux/amd64
    runtime_command: docker
    executables: [python3, iverilog, vvp]
    version_checks:                       # run once before use; output must match
      - tool_id: iverilog
        executable: iverilog
        arguments: [-V]
        expected_contains: Icarus Verilog version 13.0 (stable) (v13_0-dirty)
    image_reference: ghcr.io/silicon-evol/silicongym-codev-r1:iverilog13
    image_id: sha256:5e4dd99d...
prepared_environments: []
```

The schema is `protocol/schemas/environment-deployment.schema.json`. Keep
secrets and host-specific values (addresses, data roots, credentials) in your
own deployment inputs; never put them in Instance definitions, Records or Feedback.

## Isolation

Tool containers run with networking disabled, a read-only root file system,
dropped capabilities and per-Operation CPU, memory, process and file-size
limits. Only one job directory is writable. Model commands run by `Gym.run`
use a separate sandbox (bubblewrap or Docker) that sees only the Agent files.

## Running the tools on another machine

The trainer and the EDA tools can run on different hosts: the GPU host talks to
a relay on the EDA host over SSH. See the
[split-host deployment guide](deployment.md) and
[remote submissions](reference/public-api.md#single-user-remote-direct-submissions).

## Custom environments

You can register your own tool environment and Configuration for an Instance,
for example a different simulator version. Results from a Configuration that
has no Qualification record for that Instance are reported, but such an
Instance is not admitted to training Datasets until it is qualified. See
[Executions](reference/executions.md) and
[definition authoring](reference/definition-authoring.md).
