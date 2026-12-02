# Formal verification (bounded equivalence)

This page describes the `formal-verification` Operation used by the
VeriThoughts tasks: what the bounded equivalence check proves, how the
candidate and reference are isolated, how outcomes are scored, and how to run
it.

`formal-verification` is an ordinary Operation: Instance → Workspace → Record →
seal → runner → collector → evaluator → Feedback. It uses the standard
Scheduler, Operation worker, Evidence planes, retention and Qualification. It
is not RTL simulation in disguise, and it does not claim an unbounded proof.

## Semantics (VeriThoughts procedure)

The check follows `wilyub/VeriThoughts` `evaluation_verithoughts/evaluation_script.py`
(commit `f44c2af9`): `miter -equiv`, then
`sat -seq 50 -verify -prove trigger 0 -set-init-zero` with a 150 s budget.

| Item | Value |
| --- | --- |
| Method | Yosys `miter -equiv -flatten -make_outputs`, built-in SAT (no external solver) |
| Bound | `seq_bound` steps (default 50) of the `clk2fflogic` model; clocks are ordinary inputs |
| Initial state | all-zero for registers without an initializer; explicit initializers are honoured |
| Frontend | `read_verilog` (VeriThoughts); `-sv` only when the Configuration lists it |
| Budget | `sat_timeout_seconds` (Yosys `sat -timeout`) plus an in-container and host wall clock |
| Scope | single top module, flattened; VeriThoughts additionally checks each submodule |

## Isolation

The check runs in three `--network none` containers of the registered
`openroad-orfs-asap7-fakeram` Tool Environment (Yosys 0.68; see
[tool environments](../environments.md)):

1. `elaborate-candidate` sees only a copy of the candidate file;
2. `elaborate-golden` sees only the hash-checked reference and anonymises its
   internal names (`rename -hide`), so later logs and traces show only ports;
3. `prove` sees only the two frozen RTLIL netlists.

The candidate is never parsed by a process that can read the reference, so a
Verilog `include`/`$readmem` of an oracle path fails. The reference-side log
is kept as a `restricted` Artifact (`formal-reference-log`) rather than a
public stage log.

## Classification (evaluator)

| Fact | Outcome |
| --- | --- |
| environment fact: image/reference hash/Configuration invalid, container not started, reference elaboration failed | failed, `infrastructure_error`, 0 |
| candidate missing, unparsable, or elaboration exceeded its budget | completed, `candidate_failure`, 0 |
| miter rejects the candidate ports | completed, `candidate_failure`, 0 (interface text) |
| SAT counterexample | completed, `candidate_failure`, 0 (first mismatching output, input trace) |
| SAT budget exhausted after both sides elaborated | completed, `candidate_failure`, 0 — text says **unknown, not a counterexample** |
| proved within the bound | completed, score 1 |

The reference is qualified in this exact environment, so any timeout or error
on the candidate side is the candidate's problem. The budget row follows the
[simulation-budget rule](executions.md#simulation-budget-versus-infrastructure-timeout):
a budget exhausted after a trusted start is a candidate outcome. Each
Instance's Qualification shows that the reference proves well inside the same
budget.

Evidence:

- observations `task.formal-verification.{candidate-elaborated, reference-elaborated, proof-result, bound, counterexample-step, prove-seconds}`;
- `artifacts/formal-verification/proof-report.yaml`, written by the evaluator
  and including the port-level trace.

## Files

- Shared pack `data/shared/formal_equivalence/`: `yosys_equiv.py` (runner),
  `collect_evidence.py`, `evaluate.py`, `aggregate.py`, `common.py`,
  `environment-deployment.yaml` (only the ORFS Tool Environment).
- Instances: `data/designs/verithoughts-{prescaler,des-sbox6,up-down-counter,fsm,pagesel}`
  (VeriThoughtsBenchmark rows 173, 15, 101, 244, 285; one Design per row).

The consumer contract (parameters, outputs, `unknown`, PPA reuse) is in
`data/shared/formal_equivalence/README.md`, which ships with the data pack.

## Run

```bash
scripts/create_work.sh verithoughts-prescaler top rtl bounded-equivalence --work-id fv-demo
scripts/create_record.sh fv-demo --record-id try1
# write workspaces/fv-demo/records/try1/runfiles/rtl/Prescaler.v
scripts/seal_record.sh fv-demo try1
scripts/run_eda_scope.sh run fv-demo try1 --scope formal-verification \
  --operation-worker scripts/operation_worker.py \
  --scope-aggregator data/shared/formal_equivalence/aggregate.py \
  --deployment data/shared/formal_equivalence/environment-deployment.yaml \
  --eda-run-id try1 --timeout-seconds 1200
```

The Operation needs the registered ORFS Tool Environment (Yosys 0.68).
Reference Qualification results for the formal-verification Instances are
published in the Qualification registry like those of any other Instance.
