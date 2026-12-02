# Data pack layout

This page shows the directory structure of a Design in the restored data pack,
the Instance and Qualification registries, how logical paths map to files, and
which files a definition hash covers. The code repository ships no task data:
Instances, assets and Qualification records come from the separately
distributed [data pack](../data.md), restored into `data/`.

## Directory structure

```text
data/designs/<design>/
├── SOURCE_COMMIT
├── ASSETS_MANIFEST.tsv
├── assets/
├── snapshots/<snapshot-id>/             # optional additional source version
│   ├── SOURCE_COMMIT
│   ├── ASSETS_MANIFEST.tsv
│   └── assets/
├── lib/                                 # Design-shared helpers
└── subdesigns/<subdesign>/
    ├── assets/                          # optional overlay
    ├── lib/                             # Subdesign-specific helpers
    └── tasks/<task>/
        ├── validate.sh
        ├── evaluate.sh
        ├── evaluation.yaml             # shared Task reward policy
        ├── definition-dependencies.yaml # shared explicit runtime inputs
        ├── runners/
        └── instances/<instance>/
            ├── instance.yaml
            ├── provenance.yaml
            ├── agent-interface.yaml
            ├── source-bindings.yaml
            ├── configurations/
            ├── evaluation-plan.yaml
            ├── agent-files/
            ├── assets/                  # optional Instance overlay
            └── oracle/                  # never agent-visible

data/registry/qualifications/
├── results/                             # immutable per-key certificates
├── audits/                              # content-addressed visibility audits
└── index.tsv                            # generated Dataset admission index
```

The Instance files are described in [definition authoring](definition-authoring.md).

## Instance Registry

`data/registry/instances.tsv` maps each canonical global Instance ID to its
directory, completeness and canonical `definition_sha256`. Rebuild or verify it
with:

```bash
python3 scripts/build_instance_registry.py
python3 scripts/build_instance_registry.py --check
```

## Logical paths

References such as `designs/...`, `registry/...` and `datasets/...` are
logical paths relative to `data/`. Core references such as `scripts/...` are
repository-relative. `scripts/project_paths.py` owns this mapping; ordinary
shell commands use the physical `data/...` path. Workspace and Record metadata
and Agent access rows do not store absolute lookup paths.

## Source snapshots

By default an Instance uses its Design-root snapshot. An Instance can set
`design_snapshot.directory: snapshots/<snapshot_id>` in `source-bindings.yaml`
to select another source version within the same Design. Source commit,
manifest, Agent mounts, materialization and preflight all follow that
selection; the existence of a snapshot directory never changes the selected
snapshot implicitly. Prepare an additional snapshot with
`scripts/prepare_design_assets.sh DESIGN --snapshot ID --from-dir CHECKOUT`.

## Definition hash

The hash is built from the direct `instance.yaml` references plus the exact
files listed in each `source-bindings.dependency_manifests` document. It never
recursively hashes an entire Task or `lib/` directory.

- In scope: Agent-visible bytes, candidate and oracle contracts,
  Configurations, runners, Collectors, evaluators, aggregators, compatibility
  overlays, runner profiles and the Design Snapshot identity.
- Out of scope unless explicitly referenced: README files, alternative
  unregistered runners and runtime outputs.

A stale definition reports deterministic `added`, `removed` and
`changed(...)` paths.
