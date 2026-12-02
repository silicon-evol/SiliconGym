# scripts/

This directory holds the command-line entry points (`python3 scripts/<command>.py`
and the shell adapters) and the runtime modules that the library imports as
`veriloggym._runtime.<module>`. The split-host deployment tools are in
`deployment/`; their handbook is [docs/deployment.md](../docs/deployment.md).

The runtime architecture and module ownership are described in
[docs/maintainers/architecture.md](../docs/maintainers/architecture.md).
