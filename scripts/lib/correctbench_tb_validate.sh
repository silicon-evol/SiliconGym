#!/usr/bin/env bash
set -euo pipefail
if [[ $# -ne 2 ]]; then echo "usage: validate.sh RUNFILES_DIR CANDIDATE_PATHS_FILE" >&2; exit 2; fi
runfiles="$1"; map="$2"
printf 'tb/candidate.sv\n' >"$map"
path="$runfiles/tb/candidate.sv"
if [[ ! -f "$path" || -L "$path" ]]; then
  echo "missing candidate testbench: tb/candidate.sv" >&2; exit 2
fi
if [[ ! -r "$path" ]]; then echo "candidate testbench is not readable" >&2; exit 2; fi
if [[ ! -s "$path" ]]; then echo "candidate testbench is empty" >&2; exit 2; fi
if find "$runfiles" -type f -o -type l | awk -v required="$path" '$0 != required { found=1 } END { exit(found ? 0 : 1) }'; then
  echo "candidate contains files outside tb/candidate.sv" >&2; exit 2
fi
printf 'CorrectBench TB candidate validation passed.\n'
