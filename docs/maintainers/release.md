# Release process

The public repository contains exactly the files listed in
`release/public-files.txt` (sorted, one path per line). Task data, tests that
need task data, qualification harnesses and deployment files stay in the
maintainers' working copies and are published separately as the data pack.

## Checks

From the repository root:

```bash
python3 scripts/prepare_public_release.py                  # scan the listed working-copy files
python3 scripts/prepare_public_release.py --check-index    # scan the staged Git blobs; reject unlisted ones
python3 scripts/prepare_public_release.py --report build/public-release-audit.json
```

The default mode scans the files listed in `release/public-files.txt` in the
working copy. It rejects symbolic or oversized files, any listed path under
`data/` other than the three `.gitkeep` markers, maintainer test harnesses under
`scripts/tests/`, and text that looks like a private key, access token,
credential URL, home or data-disk path, or license-server address. It does
not look at files that are not listed.

`--check-index` reads the staged blobs instead, so a clean working copy cannot
hide something staged earlier, and it also rejects every tracked or staged
file that is not listed. CI runs this mode on the committed tree, so a new file
must be added to `release/public-files.txt` in the same change.
Run an independent secret scanner on the exported tree as well, for example
`gitleaks dir <export> --redact=100 --no-banner`.

## Working copy with private data

A maintainer's working copy usually also holds `data/`, Workspaces and local
notes. Write the allowlist into the clone-local exclude file so that only
listed files can be staged:

```bash
python3 scripts/prepare_public_release.py --write-ignore   # writes the clone's info/exclude
```

The exclude file is resolved with `git rev-parse --git-path info/exclude`, so
this also works in linked worktrees. `--write-ignore` warns when an existing
generated exclude file is stale (it no longer matches
`release/public-files.txt`); re-run it whenever the list changes.

The tracked `.gitignore` is a short conventional file for contributors. Never
force-add files (`git add -f`) to bypass the exclude rules.

## Export

```bash
python3 scripts/prepare_public_release.py --export build/SiliconGym
```

Export copies the exact checked bytes into a new directory, without following
symbolic links. It does not create a repository, commit or push. Run the unit
tests in the export (`python3 -m unittest discover -s tests -t .`) with only the
package dependencies installed.

## Data pack and Qualification

Task definitions include framework files in their hashed closures. Before a
release, rebuild the Instance Registry, re-qualify every affected family with
the release code, and publish the matching data pack. Run Qualification from
a neutral path so that certificates and audits contain no personal paths.
Restoring data or tests locally never adds them to the publication allowlist.

Pattern scans and source-license checks do not establish ownership of original
contributions, employer or university rights, patent clearance or trademark
rights. See [third-party notices](../../THIRD_PARTY_NOTICES.md).
