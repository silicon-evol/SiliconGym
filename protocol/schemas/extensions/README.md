# Optional schema extensions

Extensions use the same offline validator and shared definitions as the core.
Their schemas are loaded only when an extension kind is explicitly requested;
installing optional runtime dependencies is not needed to validate JSON/YAML.

| Group | Kinds | Consumer |
| --- | --- | --- |
| [`feedback/`](feedback/) | `public-feedback`, `feedback-history`, `feedback-composition`, `feedback-bundle` | [`veriloggym/feedback_history.py`](../../../veriloggym/feedback_history.py), [`feedback_packages.py`](../../../veriloggym/feedback_packages.py) |
| [`hf/`](hf/) | `public-instance`, `hf-export` | [`veriloggym/hf_bridge.py`](../../../veriloggym/hf_bridge.py) |

`feedback.schema.json` holds four independent resources: `publication`,
`history`, `composition` and `bundle`. History/files are enabled explicitly;
external completions also publish public Feedback. Internal operation/scope
results keep their separate evidence and visibility boundaries. Shared Feedback
IDs and options live in `common`, so core schemas do not load this extension
just to validate an identifier.

Candidate groups describe evaluated sibling completions. Their members keep
individual outcomes; the contract does not introduce a group score or select a
winner. Basic synchronous batch Feedback is part of the root schema set.

`public-instance` is a derived task metadata row. `hf-export` records local
Parquet split hashes and their source Dataset identity. They do not replace an
executable Instance or create a separate Record/Execution lifecycle. Importing
and exporting Parquet requires the `hf` extra (`python3 -m pip install -e ".[hf]"`);
schema validation does not.

```bash
python3 scripts/validate_protocol_schema.py public-instance path/to/public-row.json
python3 scripts/validate_protocol_schema.py hf-export path/to/export/manifest.json
```

Canonical `$id` values are flat URLs under
`https://veriloggym.org/protocol/schemas/`. Relative `$ref` values resolve
against those IDs, not this directory's filesystem location.

To add an optional group, register it in `EXTENSION_SCHEMA_FILES` in
[`scripts/validate_protocol_schema.py`](../../../scripts/validate_protocol_schema.py)
with stable kinds and unique IDs. Core schemas must not depend on an optional
group. [`tests/test_protocol_startup.py`](../../../tests/test_protocol_startup.py)
covers optional-group loading and isolation from the core.
