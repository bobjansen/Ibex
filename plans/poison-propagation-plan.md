# Forward poison propagation and explicit collection

**Proposed, 2026-12-14.** Start with a differential experiment on row-local
operators and limits. [SPEC §2.7](../SPEC.md#27-panic) defines the observable
behavior. Keep the existing implementation as a comparison during migration.

## Goal

An operator's inputs and its own arguments determine what poison it passes on,
discards or collects. Appending a consumer cannot change how the operator
evaluates its inputs. Today the backwards `Allowed` set in
[`mark()`](../src/ir/poison_carrying.cpp) participates in that decision.
It took separate fixes to keep a masked panic masked under an aggregate and
to collect a kept row at a limit even when the next filter drops it.

**Assume reaching a panic is rare.** A program may use assertions everywhere
and run for hours without triggering one. Optimize that execution first, then
the case of a few poisoned cells in a large stream. Dense poison is a
correctness and resource stress case. Rarity never licenses a change in results.

## Execution model

1. Lower to logical operators with explicit reads, including expression-level
   uses that require a present value. Give each operator a forward transfer
   function over its input states, one per child. Its result specifies reads
   to collect before the operator, the possible output poison, and any
   collection required immediately afterwards. No consumer permissions enter
   the function. Seed scans from source contracts, bound tables and injection.
   Treat unknown inputs conservatively.
2. Track possible cell poison by column identity, possible row poison
   (membership unknown) and possible unplaced rows (position unknown).
   Keep these independent of nullability. A poisoned cell can use null storage
   without acquiring ordinary null semantics. Clear only facts discharged by
   a collector or proven absent by the transfer.
3. Insert `CollectPoisonNode` on the exact edge where a contract requires it.
   Until every operator produces poison instead of failing, some still raise
   panics directly (non-row-local updates, windows and others; see the
   plan-independence gate's open items). Migrating them is part of step 2.
   It unconditionally checks its specified columns and/or kinds of row state
   for actual poison. Only collectors raise deferred panics. Preserve result
   order and the specified choice of diagnostic across chunks. For an extern
   inside an expression, lower the argument and its collector at the point
   of use, respecting branch masks. Never collect the entire input just to
   check a conditional read.
4. Execute the same nodes in the interpreter and generated C++. Preserve
   collectors through plan cloning, binding, serialization where applicable
   and physical planning. The emitter and `ops::` need no independent policy.
   Remove `carry_poison`, `collect_row_poison`, `reads_poison`,
   `set_carry_row_poison` and equivalent marks as each family migrates.
   Retire `when_any` with aggregate key handling.
5. Keep backwards analysis optional. Use it for dead columns, avoiding
   unused metadata and selecting plain kernels when proven safe. It may
   neither introduce nor advance collection. A collector's inputs are live
   even when no output column uses them. Disabling this pass must preserve
   results and failure behavior.

For `x = [1, 2, 3]` with only the second cell of `y` poisoned, lower
`s[filter y > 0][order x, head 2][filter x == 3]` as follows.

```text
Filter(y > 0) → TopK(x, 2) → CollectPoison(rows)
             → Filter(x == 3) → CollectPoison(result)
```

The second row takes a slot that might otherwise belong to the third. The
first collector fails before the last filter runs. With a limit of one it
succeeds. With a limit of zero no row membership is read. A poisoned payload
cell alone never makes membership uncertain.

## Runtime representation

Introduce typed, optional row and unplaced poison sets on tables and on the
chunk representations that transport them. Keep cell poison in column
validity. Replace the hidden control-character columns during the same
migration. Include zero-column tables, shared storage, slices with offsets,
chunk boundaries, parallel concatenation, lazy sources and materialization.
Never expose internal state through schemas, wildcards or exports.

Share gather, slice, concatenate, merge and row-index rebasing operations.
Reuse selection vectors or permutations already produced by kernels. Where
needed, wrap a plain kernel once per operator family, run it on the stored
values and gather metadata through row IDs. Only use this technique where
null placeholders preserve the required row mapping. Predicates, unknown
keys, aggregations and windows need their own dependency rules. Keep panic
site references valid across bindings and queries. Review the process-global
intern table separately for lookup cost and lifetime in long-lived sessions.

## Operator contracts to preserve

Turn each rule in SPEC §2.7 into a transfer test and an execution test.
Include both a consumer that discards the affected value and one that reads it.

| Family | Required behavior |
|---|---|
| Row-local updates and filters | Honor Boolean masking, selected case arms, lazy coalesce and defaults, null inspection and guarded updates. Carry unresolved predicate decisions as row poison. A later false or null predicate drops the row. Appending `count()` cannot undo masking. |
| Project, rename and bind | Drop only discarded cells, remap column identities, keep both row states. Each binding read has its own collection boundary. |
| Order | Put rows with unknown sort keys first in input order and mark them unplaced. Sort the rest. Preserve uncertain tie order on a later sort. Allow filters to drop unplaced rows and order-independent aggregates to ignore position. |
| Head, tail and top-k | Collect unplaced input and required group and top-k keys at their specified reads. Gather cell and row poison through selection. Collect kept row poison immediately afterwards, including per-group limits. Fused filter-limits must agree with separate operators. |
| Distinct and rbind | Collect every compared distinct column at its read. Move cell poison with concatenated or time-merged rows. Collect unsupported row states at the operand boundary. |
| Aggregates | Collect uncertain input membership. Propagate cell poison only to results that read it. Cover paired arguments, `count()`, endpoint selection including null-skipping, order-sensitive calls, defaults and empty groups. Collect unplaced rows for order-dependent results. |
| Group keys | For `select … by`, poison results of every candidate group agreeing on known keys and emit the possibly absent own group first, unplaced, with unknown keys and results poisoned. Handle multiple unknown keys and simultaneous result poison. Grouped updates collect keys at use. Resample collects keys where computed. |
| Grouped and ordered updates, windows | Map dependencies through each group, offset, prefix, fill direction, rolling frame or aligned bucket. Preserve edge defaults and distinguish a null answer from a missing row. |
| Joins | Gather payload cells from contributing rows. Carry row poison on both inner inputs and the preserved sides specified in §2.7. For eligible equijoins expand unknown keys against compatible distinct keys, respecting nulls, duplicate matches, left unmatched rows, semi/anti existence and unplaced pairs with unknown keys on both sides. Retain the specified collection points for other keys and predicate inputs. |
| Scalar reads, externs and sinks | Collect requested cells and relevant row states at the read. Check presence for counts and sizes. Collect observable results, exports and sink inputs even when printing is disabled. |

**Resolve the existing consumer-dependent exceptions explicitly.** SPEC §2.7
currently describes conditional collection under grouped aggregates and a
barrier for any update holding a panic. Before deleting those rules, build
fixtures where the old condition changes the outcome. Demonstrate equivalent
local collection or document a proposed semantic change with its exact
counterexample. Reconcile SPEC and `docs/index.html` before switching behavior.
Do not silently replace candidate groups or join matches with eager failure.

## Rewrite safety

**Run the forward pass last, after the rewrites, as marking runs today, but
give the rewrites the same contracts.** A rewrite must preserve the collection
obligations of the logical operators it transforms, including obligations the
forward pass will only materialize later as collector nodes. Distinguish where
collection is implemented (a `CollectPoisonNode` the forward pass inserts)
from which operator requires it (the contract). The rewrites consult the
contracts, not the nodes, so they need no collectors in the plan.

Each contract states, as data the optimizer and the forward pass share, what
the operator requires collected and over which rows: before it (reads that
need a present value, such as sort or distinct keys), at it (externs inside
expressions, scalar reads, sinks) and after it (kept rows at a limit,
uncertain membership under an aggregate). A rewrite that changes the rows or
expression masks that any of these obligations sees is illegal, whether or not
the operator itself collects. For example in
`s[filter y > 0][order x, head 2][filter x == 3]` the top-k collects nothing
itself, yet it requires its kept rows' row poison collected; moving
`x == 3` below it changes which rows that obligation covers. Ordinary
relational semantics forbid that pushdown too, but the check must not rely on
that coincidence. Grouped operations, key restrictions and join rewrites
deserve particular scrutiny: a filter on group keys pushed below an aggregate
removes rows whose uncertain membership the aggregate requires collected, and
a key restriction or join reorder changes which rows reach a key read.

Check filter merging and pushdown, key restriction, join reordering, pruning
and limit fusion against the shared contracts. In particular a filter cannot
cross a collecting extern. Done 2026-12-15: the blanket barrier is now
`update_collects_panic`, which stops R12 and the key restriction only at an
update whose `panic` is collected where it is computed (an extern argument,
a guarded update whose guard or a field reads other rows, a `panic` field
an unguarded sibling reads, a `panic` beside an aggregate). R12 also stops
at a guard that reads other rows, and the key restriction passes only an
update that reads its own row alone (both changed results before). Compare every fused implementation with its unfused
composition, including collector placement.

## Delivery sequence

### 1. Establish the reference and the experiment

- [x] Pin a baseline commit (75ddbac3) and add independent expected outcomes
  for the recent regressions (`<name>.expected`). Extend
  [the parity harness](../tests/parity/cases/README.md) to toggle each side's
  plan rewrites. The pass selector served the old-versus-forward comparison
  and was removed with the old pass for the migrated operators.
- [ ] Toggle poison optimizations (test-only), for the matrix below.
Step 1 is split so the experiment does not pay for the runtime refactor:
the forward pass does not depend on how row state is stored.

#### 1a. Forward pass on the existing representation

- [x] Implement forward transfer for row-local updates, filter, project,
  rename, order, head, tail, top-k and their fused forms. It places
  collectors over the existing hidden row-poison and unplaced columns.
  Use an explicit adapter at legacy boundaries. Preserve both row states
  and all cell sites across it. Count and report fallbacks so an entirely
  legacy run cannot pass as forward coverage.
- [x] Compare old and forward passes over the entire parity corpus with
  rewrites both off and on. One difference, resolved for the forward pass:
  a join predicate's columns and `resample` keys were collected where they
  are computed whenever a consumer read them (`panic_rewrite_barrier_key`);
  SPEC §2.7 now has them collected where they are read. Require the same **outcome** in each mode: the
  same rows and values, and success or failure alike. Collector placement
  may differ; explain each difference rather than treating it as a failure.
  The old pass is consumer-dependent on purpose in places (see "Resolve the
  existing consumer-dependent exceptions"), so record those expected
  differences as fixtures with their resolution against the specification.
  Reduce any unexplained discrepancy to a fixture before proceeding. Keep
  independent expected results even when both paths agree.
- [ ] Before starting 1b, delete the migrated operators' policy flags (done:
  the limits' `collect_row_poison` is a collector node, and no migrated
  operator's mark asks its consumers; the remaining marks are facts about
  what an input may hold, for kernel choice) and
  verify streaming performance separately for both poison-free workloads.
  **Prioritize queries that contain `panic` but never reach it throughout
  the migration.** Use data-dependent guards the optimizer cannot fold away
  and verify that the pipeline still streams. Require no regression in either
  this workload or queries where no panic is possible.
  - [x] No regression against 75ddbac3 (2026-12-14, lineitem SF-10, 8
    cores): an update, filter, top-k and projection pipeline each, with and
    without a `case { l_discount > 1.0 => panic(..), else => .. }` guard.
    Every query same or faster, outputs identical; the top-k with a guard
    was too noisy for the paired test and equal on task-clock.
  - [x] The guarded pipelines stream (2026-12-14, against 75ddbac3, same
    workload): update 0.62 -> 0.44 s, projection 0.78 -> 0.45 s, top-k
    8.7 -> 0.46 s, filter unchanged at 0.46 s; unguarded queries unchanged,
    outputs identical. Each guarded query now takes what it takes with a
    null arm in place of the panic, so what remains over the unguarded
    query is the cost of evaluating the `case`, not of poison. With the
    `case` assembled in place (f1673a65) that is 1.03-1.3x, except the
    filter (1.6x): a plain comparison is applied while the scan decodes, a
    `case` after. Collectors stream and read only what they collect; an
    aggregate whose keys are known streams and applies rule P5 afterwards to
    the poisoned cells it saw.

#### 1b. Typed row state

- [x] Replace the hidden columns with typed, optional row and unplaced
  poison sets (see "Runtime representation"), as its own change
  (3195f628). The migration checked both representations for agreement
  before switching to `RowState` alone. The IR keeps `kRowPoisonColumn` and
  `kUnplacedColumn` as names for the two parts. The join still runs over
  working columns: it attaches row state as columns on entry and detaches
  it on exit, until the join migration in step 2.
- [x] This step changes chunk transport, so it carries its own poison-free
  streaming A/B (the first two workloads below) before anything builds on
  it. 3195f628 against f1673a65 (2026-12-14, lineitem SF-10, each side
  with its own plugins): update, filter, top-k, projection and limit
  pipelines, with and without the guard. At 8 cores (16 pairs) and 1 core
  (12 pairs) no query is slower by more than 0.4% at the median paired
  ratio, the geomean is -0.8% at both, and outputs are identical. That rules
  out a material slowdown against the 2% floor; the few faster verdicts are
  below it or do not survive Holm-Bonferroni.

### 2. Migrate remaining families

- [x] Move distinct, rbind, grouped aggregates and keys, grouped updates,
  ordered calls, windows and resampling in independently testable changes.
  Remove conditional collectors once the key cases above are covered.
  - [x] distinct and rbind (040f631c): rbind keeps each row's row poison
    and unplaced mark.
  - [x] Grouped aggregates and keys (d7a16ea5): a poisoned `select ... by`
    key is always carried; `when_any` and the conditional collectors are
    gone. The old rule made the outcome plan-dependent
    (`panic_aggregate_key_consumer`: failed only with rewrites off). A
    key that may be poisoned no longer materializes the aggregate's input;
    the expansion is indexed by key, bounded by groups times key patterns.
    Against 040f631c (2026-12-15, lineitem SF-10, 8 cores, each side with
    its own plugins, 16 interleaved pairs), key guarded by a `panic` never
    reached: low cardinality 0.93 -> 0.50 s (-48%), with an ordered
    consumer 0.92 -> 0.50 s (-47%), by `l_orderkey` 4.6 -> 0.35 s (-92%);
    the poison-free aggregate unchanged (+0.9%, not significant); outputs
    identical. Dense (1 row in 28 with a poisoned key, ~300k groups):
    3.5 s and 1.6 GB, collected or dropped, where 040f631c exceeded
    120 s and 6 GB.
  - [x] Grouped updates and ordered calls (21a5f165): every
    update outside a `window` clause, without a guard or tuple fields, is
    decided forward. A field read later in a way its consumer could not
    carry (an ordered call nested in an expression) made the update
    collect its inputs (`panic_grouped_update_consumer`,
    `panic_ordered_call_consumer`). A `panic` in a hoisted aggregate
    argument is reported by the field classification, since no column
    the field reads shows it. The gate caught a 7% regression: a filter
    above a carrying grouped update bypassed the physical planner and ran
    serially. The planner now handles that filter. Against d7a16ea5 (2026-12-15, lineitem
    SF-10, 8 cores, 16 pairs): plain, guarded and guarded-with-ordered-
    consumer grouped updates by `l_suppkey`, and plain and guarded
    `cumsum` pipelines, all within the noise floor; outputs identical.
  - [x] Windows and resampling (6609f862): a `window` clause's field and a
    resample's result carry whatever reads them; a window's group keys are
    collected under its update, where they are read
    (`panic_window_consumer`, `panic_resample_consumer`). Guarded and
    tuple updates still ask their consumers; they go with the legacy pass.
    The gate caught a 26% regression on a guarded window with a filter and
    an ordered consumer above it: the carrying window tracked every row
    when nothing was poisoned, and the filter above it bypassed the
    planner. Both issues were fixed. Against 21a5f165 (2026-12-15, 8 cores,
    16 pairs): lineitem SF-10 as a TimeFrame, `window 7d` plain the same,
    guarded -12% (no collection pass before the window), guarded with the
    consumer +2.7% (p = 0.013; same plan and window build times, so not in
    the window path); `resample 1m by symbol` over prices_ts (4M rows),
    plain, guarded and guarded with a consumer: identical instruction
    counts on both sides, cycles within layout noise.
- [x] Turn every remaining direct panic in an operator into poison it
  produces, so that only collectors raise deferred panics. Add a check that
  fails when an operator panics outside a collector (for example a
  test-only mode in which any direct panic aborts the run).
  - Every operator-side raise goes through `operator_panic` (b5cedab0),
    which aborts under `IBEX_POISON_STRICT` naming its caller (`=log` names
    it and goes on). Over the unit tests and the parity corpus, with and
    without rewrites, three sites were reachable; none is now.
    `ibex_poison_strict_parity_cases` and `ibex_poison_strict_unit` keep it
    so (both fail on the runtime before the last fix).
  - A filter fused with `head`/`tail` keeps a row whose predicate is
    poisoned as a row that may not exist, collected right above, as an
    unfused limit does. Same outcomes.
  - A `panic` inside an expression no carrying rule covers (`Collects`,
    such as `fill_null(x, case { .. panic .. })`): its value is computed
    with each `panic` read as a NULL, its poison is that of the largest
    ruled subexpressions holding the `panic`, and the plan collects it right
    above the update (`collected_above`).
  - Decided 2026-12-15: SPEC's general Propagation rule replaces the
    "collected at once" rule. Every pure row-local built-in carries the
    poison of all its arguments (named ones too); `fill_null` reads its
    fallback only where its value is null, as `coalesce` does. `Collects`
    is left for genuine collection points (an extern call's argument), and
    the rewrite barrier for updates that collect a `panic`
    (`update_collects_panic`). `panic_rewrite_barrier` now succeeds;
    `panic_fill_null_fallback{,_keeps}` cover a used and an unused poisoned
    fallback. Still collected where computed, contrary to SPEC, and kept
    plan-independent by the barrier: a `panic` in a guarded update whose
    guard or a field reads other rows (legacy pass), in an unguarded field
    a sibling reads (fields run in order there, so the reader would see the
    poison before the clause's rules apply), beside an
    aggregate in a grouped field, in a `window` clause field, and under a
    Transform call such as `with_timezone`. Any other guarded update is
    decided by the forward pass as its fields' `case` forms
    (`ir::guarded_field_expr`: `case { guard => value, else => old }`). The
    runtime keeps its general guarded path in a carrying mode (any field
    carries, or row state arrives): the guard is computed once with its
    poison, the fused paths and speculation are skipped, each field runs
    once on the matched rows over the columns it reads (SPEC.md 5.3), and
    `lay_guarded_poison` puts its poison, the guard's and the old cell's on
    its column; every other column and the row state are the input's
    (`panic_guarded_update{,_keeps,_masks,_untouched,_untouched_dropped}`).
    A field the nested or inspecting rule covers is evaluated for value
    and poison together, node by node and each node once
    (`evaluate_nested_carrying`): a `case` is its kernel in carry mode, one
    selection in which a poisoned condition takes no arm, so no later arm
    runs on that row (SPEC.md 5.3); `coalesce`, `fill_null`, `&&`/`||` and
    the nodes above them run over their operands' columns; a subtree with
    none of these keeps its kernels and P1 (`panic_case_lazy{,_keeps}`,
    `panic_case_poisoned_condition{,_keeps}`). `coalesce` and `fill_null`
    take the same selection (`eval_coalesce_lazy`): each argument runs on the
    rows every earlier one left null, always when carrying and otherwise when
    a later argument is more than a column or literal
    (`{,panic_}{coalesce,fill_null}_unused_cast`). A guarded update reads its
    snapshot, so its fields may read each other and the guard its own
    destination. `fill_null`'s literal-fallback kernel
    takes only a literal fallback; any other runs per row
    (`panic_fill_null_column_fallback{,_keeps}`). Tuple updates are forward
    too: each tuple source is marked and settled as a plan of its own, its
    columns' poison reaches the tuple's aliases (all of them, as the IR does
    not know which column is which) or, for `update = expr`, the source's
    own names, and its row poison and unplaced rows are collected at its
    root, since binding is by position (`settle_tuple_sources`,
    `panic_tuple_update{,_keeps}`, `panic_tuple_merge`). Fixed on the way:
    the schema of `update = expr` now includes its source's columns
    (`update_merge_select`). Noted, not changed: an unguarded update's
    fields see an earlier field's overwrite of an existing column, a
    guarded one's do not, and an unguarded field cannot read a new sibling
    at all.
  - Nets the corpus does not reach still call `operator_panic`: a `panic`
    in a `window` clause's field or in a non-row-local field outside a
    hoisted argument, keys the pass collects below their operator, and the
    join sites (next item).
- [ ] Migrate joins with bounded expansion. Before allocating, use checked
  arithmetic to bound candidate rows and bytes from actual poisoned rows,
  compatible keys, duplicate fanout and two-sided pairs. Bound intermediate
  work too. A single poisoned key can match millions of rows.
- [ ] Process oversized expansions in bounded batches or defer materialization
  while preserving order and multiplicity. If resources are exhausted,
  report a distinct resource-limit error. Do not synthesize a user panic
  because a physical allocation exceeded a budget. Test just below and above
  the bound, including a later filter that removes every uncertain match.
  The dense and high-fanout performance gate below applies to this step and
  to grouped aggregate keys, not only at the end.
- [ ] Route REPL scalar reads, defaults, binding reads and related AST
  shortcuts through shared lowering and IR execution. Share fallback syntax
  and type validation. Evaluate only the chosen fallback. Test statement
  execution, whole-script planning and generated code against each other.
- [ ] Remove legacy adapters, hidden columns, policy flags, backwards
  correctness logic and redundant backend decisions. Keep the forward
  reference configuration and differential tests in CI.
- [ ] When finished, state the operator contracts in SPEC §2.7 (and
  `docs/index.html`), delete this plan and leave its entry in the plans
  README. The plan is not the lasting description of poison.

## Verification matrix

| Plan rewrites | Poison optimizations off | Poison optimizations on |
|---|---|---|
| Off | Forward reference | Isolate metadata and kernel choices |
| On | Isolate rewrites and fusion | Production |

The "poison optimizations off" column exists only once 1a lands: today the
backwards pass decides correctness and cannot be disabled. Do not build the
matrix before then.

Run each configuration through both backends and compare with the reference.
Today `PARITY_NO_REWRITES=1` changes the compiled side while the interpreter
keeps rewrites. Extend the runner to control each side explicitly. Combine
ordinary fixtures with `PARITY_INJECT_SEEDS`, generated consumer variations,
multiple chunk sizes and thread counts. Compare schema, values, nulls,
ordering where specified, effects and failure kind. Allow different panic
messages across plans only where multiple sites can legitimately win.
Check exact diagnostics for a single site. Include effect cases, REPL tests
and bound-plan round trips outside the single-result runner.

Vary poison before, at and after limits, in discarded columns, on both join
sides, at chunk boundaries and inside masked expressions. Verify a deliberately
removed collector and an illegally pushed filter both fail the suite. Run
full CTest for IR, lowering and codegen changes and rebuild plugins after
public header or runtime changes.

## Performance gates

Follow [MEASURING.md](../MEASURING.md) and use release builds. Compare
pinned baseline and candidate commits with `benchmarking/compare_ibex_git.sh`.
Use identical inputs and verify output before timing. Start with streaming
filter, update, projection and limit pipelines, then add each migrated family.
Each gate attaches to the step whose risk it measures: the poison-free
workloads to 1a and especially 1b (chunk transport), the dense and
high-fanout workload to the join and aggregate key migrations.

| Workload | What to establish |
|---|---|
| No possible panic | Retain plain kernels, streaming and parallelism. |
| Panic present, never reached | Primary workload. No dense masks, row-ID columns, extra full scans, forced materialization or per-row registry work solely because a panic is possible. |
| Rare actual poison | Sweep one affected row per query and per several chunks. Measure sparse propagation separately from terminal failure. Include masked, dropped and collected cases. |
| Dense or high-fanout poison | Verify bounded memory, deterministic behavior and useful diagnostics. Keep these timings separate from common-case decisions. |

Allocate sparse metadata on first use. Check once per batch where possible.
Measure elapsed time, throughput, allocations, peak memory and operator
profiles across row counts, widths and core counts. Set a practical regression
margin before running paired A/B trials. Use the repository's Wilcoxon
procedure and repeat noisy comparisons until the data can rule out a material
slowdown in both poison-free workloads. A non-significant result alone is
inconclusive. Keep raw measurements in persistent ignored storage. Commit
reusable fixtures and reproduction instructions.
