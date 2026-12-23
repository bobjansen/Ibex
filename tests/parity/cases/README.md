# Parity cases

Each `<name>.ibex` here is run two ways and the results are compared:

1. **transpiled** — `ibex_compile <name>.ibex --table-entry-point`, the emitted
   C++ compiled and linked against `structured_runner.cpp`.
2. **interpreted** — `structured_runner` parses + lowers + `interpret()`s the
   same source and `compare_tables()` against the transpiled `ibex_generated_execute()`.

A mismatch, or a case that fails to transpile, fails `ctest`
(`ibex_parity_interpreter_vs_transpiled`). This is the load-bearing check that
`ibex_compile` and the interpreter agree.

## `<name>.unsupported` markers — the conformance gate

The harness is a **conformance gate**, not an allowlist. Historically a case
that `ibex_compile` could not yet handle simply wasn't added, so
interpreter-only features were invisible. Now every case must either transpile
**or** carry a `<name>.unsupported` marker file whose **first line** is a
one-line reason (workstream + plan reference).

For a marked case the harness instead checks:

- `ibex_eval <name>.ibex` **succeeds** — it is still valid Ibex the interpreter
  runs (catches an invalid case, or an interpreter regression).
- `ibex_compile <name>.ibex` still **fails** — if it starts succeeding the
  marker is stale: the suite fails and tells you to delete the marker and let
  the case run for real.

So closing a transpiler gap = deleting its markers. Add a marked case for a
construct the interpreter supports but `ibex_compile` does not, pointing at the
plan or issue that will fix it.

Current markers:

| Case | Reason |
|------|--------|
| _(none)_ | |

W1a (`map { }` on `ibex_compile`) is closed — `map_rows` runs for real.

Each file should have one result expression. The runner compares the final
table only. Put independent queries in separate files so each result reaches
the comparison and substitution checks.

## `<name>.fails` markers — cases that must fail

A case with a sibling `<name>.fails` must fail on **both** sides: the
interpreter's error and the transpiled program's must each contain the
marker's first line (for example `panic: zero divisor`). A case that succeeds,
or fails with another error, on either side is a mismatch. The `panic_*` cases
use this; `panic_untaken` is the matching case that must run.

## `<name>.expected` — the table a case must give

The comparison above checks that the two sides agree, not that they are
right. A case with a sibling `<name>.expected` must also give the table that
file's program evaluates to: a `Table { }` literal worked out by hand from
SPEC.md, never pasted from either side's output. Values are compared, not
bitmap backing. A case that must fail cannot also have one. The poison cases
whose outcome a rewrite or a consumer once changed carry one, so that a
change that makes both sides wrong the same way still fails.

## Poison injection — `PARITY_INJECT_SEEDS=N`

With `PARITY_INJECT_SEEDS=N`, every case that does not have a `.fails`
marker also runs with its `Table { }` literals poisoned by the testing hook
(`include/ibex/runtime/poison_inject.hpp`, set by `structured_runner`): for each
seed 1..N, a fifth of the cells, then half the columns whole. The cases are
then compiled with `ibex_compile --poison-literals`, which marks the plan as
the interpreter marks it when the hook is on. For each injection
`structured_runner` checks that:

- the interpreter and the transpiled program agree: both fail on the same
  panic, or both give the same table. The panic is usually an injected one,
  but may be one of the case's own when an injected cell leaves a row that
  carries it undecided;
- a table they give does not depend on the poisoned cells: the interpreter
  gives the same table with those cells left as they were, nulled, and given
  other values (Int64, Float64 and Bool columns). A kernel that drops poison
  it should have collected usually lets one of those change the result.

CI runs it with three seeds. To run one case: `PARITY_INJECT_SEEDS=3
PARITY_CASE=<name> BUILD_DIR=build tests/parity/run_parity.sh`.

## Plan independence — `PARITY_COMPILED_REWRITES`, `PARITY_INTERPRETER_REWRITES`

A query's outcome, its table or its failure, must not depend on which plan
rewrites ran (SPEC.md, "Plan rewrites"). Each side's rewrites are set on their
own, both on by default:

- `PARITY_COMPILED_REWRITES=0` compiles every case with `IBEX_PLAN_REWRITES=0`
  (`include/ibex/ir/optimizer.hpp`): the rewrites that move filters, limits
  and keys leave the plan as lowered. `PARITY_NO_REWRITES=1` means the same.
- `PARITY_INTERPRETER_REWRITES=0` runs the interpreter side, `structured_runner`
  and `ibex_eval` for effect cases, with `IBEX_PLAN_REWRITES=0`.

When the sides differ, a case whose outcome depends on the plan fails as a
parity mismatch; when the query fails in both, the panics they report may
differ (`IBEX_PARITY_ANY_PANIC`): a query that several poisoned values could
fail reports the one its plan collects first. Two plans may build a column
with kernels that differ only in keeping an all-valid bitmap, so a mixed mode
compares values, not bitmap backing. With both off, the sides run the same
unrewritten plan and are compared strictly. Combine either with
`PARITY_INJECT_SEEDS` to check poisoned inputs too; CI runs
`PARITY_NO_REWRITES=1` with three seeds in a separate advisory job. The
production parity run with both sides optimized remains blocking. An
`IBEX_PLAN_REWRITES` in the caller's environment is ignored.

## Poison fast paths — `IBEX_POISON_OPTIMIZATIONS=0`

The runtime reaches a result some faster way than its general path in
several places where poison may arrive: it streams a poison filter, aggregate
or collector, streams a join's probe side, indexes and skips a join's
poisoned-key scan, tries a guarded update plainly, and takes the `case`
kernel's else-arm shortcut while carrying (`runtime::poison_optimizations`).
With `IBEX_POISON_OPTIMIZATIONS=0` in the environment both backends take the
general path everywhere, and plans are marked as if every source column might
hold poison (every literal, and every column of a table the interpreter
scans), so the carrying paths run over clean data too. With both rewrite settings off as well, that is the
forward reference configuration, which CI runs in the advisory job:

    IBEX_POISON_OPTIMIZATIONS=0 PARITY_COMPILED_REWRITES=0 \
        PARITY_INTERPRETER_REWRITES=0 PARITY_INJECT_SEEDS=3 \
        tests/parity/run_parity.sh

A difference from the default run is a fast path's bug. Unit tests that
assert a fast path fires fail under the switch; that is expected.

## One-row chunks — `IBEX_CHUNK_ROWS=1`

The corpus's tables are small, so every operator that runs a chunk at a time
sees each one whole, and a step wrongly taken for row-local (an update whose
aggregate would reduce each chunk on its own) gives the same answer as
reading every row. With `IBEX_CHUNK_ROWS=1` every chunk is one row, and that
step gives a different one. CI runs it in the advisory job:

    IBEX_CHUNK_ROWS=1 PARITY_INJECT_SEEDS=3 tests/parity/run_parity.sh

A case that depends on it holds its answer in a `.expected` file: the two
backends share the runtime, so they would agree on the wrong one.

## `../effect_cases/` — scripts whose statement order is the point

Scripts with effects (`csv::write(...)` between two reads) cannot be compared by
`structured_runner`, which interprets one lowered plan and so has no sinks. Each
`../effect_cases/<name>.ibex` is run as a transpiled program and through
`ibex_eval`, and the final printed table is compared. A case reads back what it
writes, so a statement that ran out of order changes the table. A case writes
its files in `@DIR@`, which the harness replaces with a directory of that run and
case. It empties the directory before each of the two, for a stale file would hide
an ordering bug.
