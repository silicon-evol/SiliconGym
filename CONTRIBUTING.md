# Contributing

Thanks for helping improve SiliconGym. Bug reports, documentation fixes, new
task families and framework improvements are all welcome.

## Development setup

```bash
git clone https://github.com/silicon-evol/SiliconGym
cd SiliconGym
python3 -m venv .venv && . .venv/bin/activate
python3 -m pip install -e ".[data]"
python3 -m unittest discover -s tests -t .
```

SiliconGym runs from a source checkout, so install it in editable mode (`-e`)
in a virtual environment as above. The unit tests need no task data, EDA
tools, Docker or network. To exercise real EDA runs, restore the data pack and
run the examples ([quick start](docs/quickstart.md)). The
[runtime architecture](docs/maintainers/architecture.md) describes how the
modules in `scripts/` are organized.

## Before opening a pull request

- Run the unit tests and `python3 -m compileall -q veriloggym scripts examples tests`.
- Run `python3 scripts/prepare_public_release.py` and, once your changes are
  staged, `python3 scripts/prepare_public_release.py --check-index`. CI runs the
  `--check-index` form on the committed tree: it rejects any tracked file that
  is not listed in `release/public-files.txt` and scans the listed files for
  secrets, private paths and license-server addresses. When you add or remove
  a file, update `release/public-files.txt` (sorted, one path per line).
- Keep changes focused; explain the behaviour change and how you tested it.
- Do not commit task data, Workspaces, credentials, host names or private paths.
  `data/`, `workspaces/` and `.silicongym-data/` are ignored by Git.

## Changing framework code and Qualification

Many task definitions include parts of the framework in their hashed file
closure, for example the CodeV-R1 execution pack depends on modules in
`scripts/` and `veriloggym/`. Changing such a file makes those Instances'
definitions change, and their Qualification records become stale until the
Instances are qualified again. This is intended: a score must always come from
exactly the code that was qualified. Maintainers re-qualify the affected
families and publish a matching data pack with each release. If your change
touches runtime code, say so in the pull request; you do not need to run the
qualification yourself.

## Adding a task family

See [definition authoring](docs/reference/definition-authoring.md) and the
[published layout](docs/reference/published-layout.md). A new family needs
Instance definitions, an execution pack (runner, Evidence collector,
evaluator), a tool environment built from open-source tools, and Qualification
records showing the reference answer passes. Task data goes to the data pack,
not to this repository.

Only open-source EDA tools are supported in this repository and its data pack.
Please do not contribute scripts, configurations or results for commercial EDA
tools.

## License

By contributing you agree that your contributions are licensed under the
[MIT License](LICENSE).
