# Protocol catalogs

These catalogs govern public names used by the normalized Evidence protocol:

- `metrics.yaml` defines common metric semantics, accepted value types and
  units, and the context required before a value may claim comparability.
- `units.yaml` defines quantities and safe context-free conversions. A
  contextual unit such as `liberty-area-unit` deliberately has no conversion
  factor.
- `retention.yaml` defines canonical Boolean retention keys, their defaults,
  and legacy aliases that expand to canonical keys. Configurations may use the
  aliases; final Artifact manifests must use canonical keys.

Validate them with:

```bash
scripts/validate_protocol_schema.py metric-catalog protocol/catalogs/metrics.yaml
scripts/validate_protocol_schema.py unit-catalog protocol/catalogs/units.yaml
scripts/validate_protocol_schema.py retention-catalog protocol/catalogs/retention.yaml
```

Unregistered common names are rejected. Tool, Task, and user metric/unit
extensions use `tool.*`, `task.*`, and `user.*`; custom retention keys use
`keep-tool-*`, `keep-task-*`, and `keep-user-*`. The `legacy.*` metric/unit
namespace and the retention aliases exist only for migration adapters.

Metric and retention entries have a `status` of `stable`, `experimental` or
`deprecated`.
Catalog additions require representative source Evidence and tests. Renaming a
public identifier changes its meaning and must not be treated as a cosmetic
edit. A long-term revision/archive policy for catalog entries is not yet
defined.
