# Qualification and Agent-view audit contracts

`qualification.schema.json` is a library containing two independent resources:

| CLI kind | Definition | Consumer |
| --- | --- | --- |
| `qualification-result` | `$defs/certificate` | Qualification registry and training admission |
| `agent-view-audit` | `$defs/agentViewAudit` | Agent disclosure/isolation checks |

These schemas load only when their kinds are validated. Each resource keeps its
own absolute `$id`, required evidence, exact-definition bindings and semantic
checks. Loading them on demand does not bypass qualification: training
admission still requires the applicable current certificates.

Validate with the kind name and `scripts/validate_protocol_schema.py`. When
using an external JSON Schema validator, select a named resource; the
containing library rejects direct document validation until a resource is
selected.

Concrete certificates, audits and configuration payloads are data, not source:
they are distributed with the [data pack](../../../docs/data.md) under
`data/registry/qualifications/`, not with this repository.
