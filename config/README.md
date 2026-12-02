# Deployment configuration

`config/environment-deployments.yaml` maps the logical tool environments named
by Instance Configurations to what is installed on this machine, normally
pinned container images. It is a local file and is not tracked in Git.

Start from the example for the open-source tool images:

```bash
cp config/examples/environment-deployments.open.yaml config/environment-deployments.yaml
```

That example is for Docker's containerd image store; with the classic image
store copy `config/examples/environment-deployments.open.classic.yaml` instead
(see [image stores](../docs/environments.md#image-stores)).

The format, the published images and how to add environments are described in
[docs/environments.md](../docs/environments.md). The schema is
`protocol/schemas/environment-deployment.schema.json`.

Keep host addresses, data roots and credentials in your local deployment
inputs, never in shareable definitions, Records or Feedback. Global retention
defaults live in `protocol/catalogs/retention.yaml`; each EDA Run freezes its
own policy.

The data pack describes each qualified tool environment (tools, versions,
build recipe and image ID) in `data/shared/<family>/tool-environments/`.
