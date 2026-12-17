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
- [x] Toggle poison optimizations (test-only), for the matrix below.
  - [x] Kernel choices: `IBEX_POISON_OPTIMIZATIONS=0`
    (`runtime::poison_optimizations`) sends every runtime fast path to the
    general path kept beside it: streaming poison filter, aggregate and
    collector, a join's streamed probe side, the known-key index and the
    poisoned-key scan skip, the optimistic plain guarded update, the
    carrying `case` else-arm shortcut. The forward reference (no rewrites
    on either side, switch off, three injection seeds) passes over the
    whole corpus and runs in the advisory CI job. With the switch off only
    the unit assertions that a fast path fired fail; a collector removed
    from the general path fails the reference run and not the default one.
    Not covered: the emitter's compile-time join-chain streaming
    (`ops::join_chain`).
  - [x] Metadata: treat every source column as possibly poisoned, so the
    plan's marks are exercised where nothing is poisoned. Done: under the
    same switch (now `ir::poison_optimizations`) the interpreter marks
    every plan as if every column of every scanned table and every literal
    may hold poison; that covers the compiled script path, which the
    interpreter marks at run time. `ibex_compile` marks a single-plan
    program as for `--poison-literals`: 180 of 208 cases' compiled code
    changes. A carrying aggregate's general path made to fail is reached
    by 30 panic-free cases in the reference run and none by default.
    Not covered: a compiled single-plan program's scanned tables, whose
    columns the compiler does not know.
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
- [x] Migrate joins to a separate streaming path for poisoned keys. Rows
  with a poisoned key are rare, so the clean rows keep the ordinary join and
  the poisoned ones get a path of their own. Generate uncertain matches on
  demand. Fanout never decides whether a user panic is collected. Slice
  limits govern working memory only. Keep checked arithmetic and report
  genuine allocation or representation failures separately from user panics.
  - [x] First, collect every key the join does not carry below it. Today
    the pass leaves such keys to the join (`poison_carrying.cpp`, "Keys
    reach the join, which collects them where it reads them"), which raises
    them itself (`check()` -> `first_panic` -> `operator_panic`). Checked
    2026-12-16: a left join whose right key is poisoned,
    `(s left join k on y)` with `k`'s `y` a reached `panic`, fails under
    `IBEX_POISON_STRICT=1` with "raised ... outside a collector", rewrites
    on and off. No parity fixture covers a poisoned right key of a left,
    semi or anti join. Have the pass put a collector on that child, directly
    below the join and reading only the key columns, and keep plan rewrites
    from moving anything between the two. Add that query (and its semi and
    anti forms) as fixtures, run in strict mode as well.
    Done: `join_uncarried_keys` names them per side for `settle`'s
    collector; the pass runs after the optimizer on every path, so no
    rewrite lands between. `panic_join_{left,semi,anti}_right_key` and
    `panic_join_take_key` (a match selection carries neither side) failed
    strict mode before.
  - [x] Establish the same precondition at every entry point, not only in
    the planner. `join_tables` is public (`runtime/interpreter.hpp`) and
    every `ops::join*` calls it directly, bypassing the pass. Each such
    entry collects the keys it does not carry and the columns a predicate
    reads as an explicit collector before the split, so the split's
    assertion can only fire on an internal error, never on a user `panic`.
    Test direct `join_tables` and `ops::join*` calls with a poisoned
    non-carried key (left, semi, anti) and with a poisoned predicate input:
    each fails with the user's panic message, not an assertion, and passes
    strict mode.
    Done: `join_tables` collects by the pass's own rules
    (`ir::join_uncarried_keys`, `ir::join_predicate_reads`). A predicate's
    reads now respect `left(..)`/`right(..)` in the pass, at the entry and
    in the wrapper's `check()`: before, every predicate name was collected
    on both sides, so poison in a same-named column the predicate does not
    read failed the query (`panic_join_predicate_other_side{,_keeps}`).
  - Apply this split only to joins eligible under
    `ir::join_expands_poisoned_keys`. For left, semi and anti joins the
    collector below the join (previous item) has already resolved poisoned
    right keys. Assert that invariant at the split, in place of
    `first_panic`. Silently removing those rows could turn a possible match
    into a certain nonmatch.
  - Let P_L and P_R be the rows whose keys are poisoned on each side.
    Run the ordinary kernel on `join(L \ P_L, R \ P_R)`, then emit the
    additional rows of SPEC §2.7 *Joins*:
    - each row of P_L with each clean row of R that agrees with it on its
      known keys: the left row with that row's key, may not exist (the
      matches). A left join also emits the row unmatched, its key poisoned,
      may not exist when anything agrees. A semi join emits it once if
      anything agrees, an anti join always, both with the key poisoned and
      may not exist when anything agrees;
    - inner only: each clean row of L with each row of P_R that agrees, the
      symmetric case;
    - inner only: each pair from P_L x P_R that agrees where both keys are
      known: may not exist, unplaced, unknown keys poisoned.
    SPEC leaves a join's row order unspecified, so the uncertain rows may
    follow the clean ones. SPEC is unchanged.
  - Implement one resumable `PoisonJoinCursor` in `poison_join.cpp`.
    Start with a scan of the opposite side for each rare poisoned row.
    Compare known components using the kernel's equality and null rules.
    Preserve duplicate matches. Stop at the first compatible row for semi
    and anti joins. Only add an index on known components if measurements
    justify it for repeated patterns. Bound index memory and fall back to
    scanning. With no known components, enumerate eligible rows directly.
    A scan per poisoned row bounds memory, not time: O(P x N) for P poisoned
    rows against N on the other side. Rare poison does not notice; the
    dense gate will show it as time, and that is where an index earns its
    place.
  - Resume even within one row's matches. Buffer only the current slice of
    row-ID pairs and gather its columns according to `ir::plan_join_output`.
    Take each resolved key component from the side that supplies it, using
    the kernel's output type and conversions. Carry payload poison and row
    state through the same gather. Test mixed widths and categorical keys.
  - Limit each uncertain slice by both `chunk_rows` and bytes, including
    variable-width payloads and scratch space. Flush before the next row
    would exceed either limit. Allow a single representable oversized row
    to make progress. Never build a list of all matches before slicing.
  - [x] Have `build_poison_join` emit the clean result followed by lazy
    cursor slices. Drop any carried left ordering claim before emitting
    the first chunk if more rows may follow. Both inputs and the clean
    result may remain materialized initially.
  - [x] Share that cursor with `join_carrying_poison`. A caller requesting
    a complete table can drain it. Concatenating all slices before a
    downstream filter is an interim implementation only.
    Done: `split_poisoned_keys` and `PoisonJoinCursor`
    (`src/runtime/poison_join_cursor.hpp`); slice limits are
    `OperatorGrainPolicy::poison_join_slice_{rows,bytes}`.
    `PoisonJoinOperator` looks one slice ahead, so the clean rows keep their
    ordering claim when nothing follows. The split and the wrapper's
    `check()` assert what used to raise through `first_panic`. One change in
    behaviour: an inner join with both keys poisoned used to make a P_L x
    P_R pair twice when a value appeared on both clean sides (once by the
    kernel over two expanded rows, once in `poisoned_pairs`); it is now made
    once. Eager and compiled execution still drain the cursor
    (`join_carrying_poison`) until the next item.
  - [x] **Finish the migration in eager and compiled execution.** Pass
    chunks through streamable consumers in all backends. Materialize only
    at a consumer requiring the whole input or an API returning a complete
    result. For a join followed by a row-local filter, gather and filter
    each slice before requesting another. Only surviving rows accumulate
    in the result. Keep collection at the same logical boundaries.
    - Compiled: the emitter writes one `auto tN = ibex::ops::<op>(...)` per
      IR node, each a whole `Table`, so a join then a filter is
      `ops::join` materialized, then `ops::filter` over it. Emit a join and
      the row-local chain above it as one `ops` call that runs the operator
      pipeline, so there is one streaming implementation. Do not add a lazy
      table type flowing between `ops` calls.
    - One decision of what belongs to the chain, shared by the runtime and
      the emitter. The emitter must not discover pipelines itself: two
      implementations deciding independently which execution
      transformations are legal is the problem this refactor removes. Put
      the rule in one IR-level function both call, and have the runtime's
      operator building use it too, not a copy. Whole-column externs stay
      barriers (SPEC 11.3; the poison filter's fix keeps an extern predicate
      materialized). Base the rule on `ir::is_subset_evaluable_expr`, which
      is conservative today: it refuses an unknown callee (an extern or a
      plugin), aggregates, transforms, generators and ranks, and walks named
      arguments. Do not add an extern flag to `CallExpr`: it would have to
      be kept through lowering, cloning, rewriting, serialization and code
      generation, the kind of dependency this refactor removes. First
      establish that the existing predicate suffices: the guarded and
      `panic` pipelines the earlier gates measured must still stream under
      it. Replace the runtime's own checks with it too (the poison filter
      uses `is_row_local` plus `expr_calls_extern`; `is_row_local` admits
      any callee that is not a column-only built-in). A built-in the IR
      registry does not classify then costs streaming, never correctness.
      Explicit extern metadata becomes worthwhile only to admit externs
      proven elementwise. Test a join followed by a filter with an extern
      call in both backends: same chain, the extern called once.
    - Eager: `materialized_node.cpp` (the materialized-node join) and
      `runtime_entry.cpp` (a join built outside `build_poison_join`) call
      `join_table_impl` directly. Route them through the operator, or drain
      the cursor only where a complete table is the API.
    Done (a7fe855c): the rule is `ir::is_chunkwise_step`, and
    `ir::poison_join_below_chunkwise_chain` finds a chain. The emitter writes
    such a join and its chain as one `ops::join_chain`, which runs the plan
    through `interpret`; the poison filter streams by the same rule. Over a
    poison breaker, a filter that is not chunkwise runs whole (it ran per
    slice before, calling a column extern once per slice), and a chunkwise
    update streams instead of taking the whole-table fallback. The existing
    predicate sufficed: every parity case, with injection, and the guarded
    and `panic` predicates measured earlier stream under it. The eager sites
    stay: a temporary probe in the drain found no interpreted query, parity
    case or test that reaches them with a poisoned key, since every join
    that carries poison is built by `build_poison_join` first. The cursor is
    drained only where `ops::*_join` returns a whole table.
  - [x] Delete `expand_poisoned_keys`, `poisoned_pairs`, `zero_of` and the
    three `operator_panic` sites needed only for rewriting key cells, and
    `first_panic` once the collector below the join makes it the assertion:
    no join site then raises a panic itself.
  - [x] Prove laziness and bounded memory alongside the existing join
    fixtures. Partly done (`tests/test_poison_join_cursor.cpp`): a pulled
    slice makes only its rows (`rows_generated`), row and byte limits with
    a wide string row, duplicates across slice boundaries, two-sided poison,
    known null keys on either side, Categorical against String keys, semi
    and anti, and a 200 000-match join whose filter drops every uncertain
    row (its companion keeps one and panics). Since a7fe855c also: the
    same through `ops::join_chain` without draining
    (`poison_join_drains`), a column extern over the join called once
    (ordinary and poison filters), and a chunkwise update delivering the
    clean rows before the first uncertain slice fails. Done for peak live
    candidate storage too: `poison_join_storage` charges each slice its
    byte budget until the last of its columns is freed, which counts the
    uncertain rows apart from inputs, the clean result and output. A filter
    dropping every match holds one slice at a time, the same peak at 4x the
    fanout: 65 520 bytes against a 64 KiB budget interpreted (20 000 and
    80 000 matches), 3 MiB with the default slices through `ops::join_chain`
    (200 000 and 800 000); the whole-table `ops::inner_join` holds 38 MiB at
    800 000. The charge sees slices, not copies of their rows: a consumer
    that gathered them into one table is caught by the streaming tests
    (clean rows delivered before the first uncertain slice fails, for a
    filter and an update). Mutations caught: no charge, an operator that
    keeps a slice alive, a filter that materializes its input. As planned,
    alongside the parity matrix with injection; each new test fails first:
    - Give one poisoned row more matches than a slice. Pull one slice,
      then stop. Count generated pairs to prove the remainder was never
      produced. Check row and byte limits, including a wide string row.
    - In interpreted, eager and compiled queries, filter away every
      uncertain match after a high-fanout join. Require success and measure
      peak live candidate storage as fanout grows, separately from inputs,
      the clean result and final output. It must stay bounded by the slice
      workspace plus the largest single row. Keep one uncertain match in
      a companion case and require the original panic at collection.
    - Cover duplicate keys across slice boundaries, two-sided poison,
      known null components and right-key collection on non-inner joins.
  - Measure in release builds against the commit before: a poison-free join
    (unchanged), a join with a `panic` it never reaches, and rare actual
    poison (one key per query). The dense and high-fanout gate below applies
    here and to grouped aggregate keys; report its time separately from its
    memory (see the scan's O(P x N) above).
    Done for the cursor (98ddd719, 920f9b59; 2M x 1M rows, 8 cores, medians):
    poison-free 7.5 -> 7.6 ms and an unreached `panic` 82 -> 81 ms (noise);
    one poisoned key 1219 -> 363 ms (peak RSS 460 -> 251 MB); ten keys,
    10M uncertain rows dropped by a filter, 7922 -> 703 ms (1834 -> 251 MB).
    Compiled, a7fe855c against d0c3402b (same queries, whole-program wall
    time including data generation, 8 cores, medians of 5): poison-free 120
    -> 120 ms and unreached 110 -> 120 ms (10 ms timer resolution); one key
    580 -> 500 ms (340 -> 235 MB), left join 550 -> 470 ms (333 -> 189 MB);
    ten keys 2150 -> 830 ms (1210 -> 235 MB).
    Dense gate (548b24bc, 200k x 1M rows, 8 cores, join time, medians):
    memory stays flat (59 -> 71 MB peak RSS from 1 to 1000 poisoned rows).
    On one key, time follows the output: 1M uncertain rows a poisoned row,
    ~40 ms each (88 / 426 / 3962 ms for 1 / 10 / 100 rows). On { y, g } with
    g known (~1000 matches a row) the scan dominated: 137 / 975 / 9384 ms for
    10 / 100 / 1000 rows. So an index on known components (9ea067ee): built
    by the second row with a pattern, within `poison_join_index_bytes`,
    candidates checked by the scan's comparison, same rows in the same
    order. After: 68 / 77 / 178 ms (same RSS); two poisoned rows 56 -> 67
    ms, the build costing about one scan more than it saves; poison-free,
    unreached and one-key queries unchanged.
  - [x] Stream the probe side as the poison filter streams, so a clean
    probe chunk takes the ordinary streaming join.
    Done (7adc9f38): when the planner would stream the join and the
    materialized build side holds no poison, probe chunks without poison
    take the ordinary streaming join; a chunk holding any poison is kept
    whole and joined after them by the whole-table poison path, against the
    whole build side. A probe that arrives as one chunk (every in-memory
    pipeline today), or whose every chunk is kept, gives the whole-table
    path's output, claims included. A build side that fails drains the probe
    first, so the probe's error is still reported first: the injection
    parity run with rewrites off caught a later probe panic losing to the
    build side's. Measured (4abcc339 -> 7adc9f38, 10M-row Parquet probe
    joined to 1M, 8 cores, medians of 5): poison-free 170 -> 170 ms; one
    poisoned key in the last or the first row 1800 -> 310 ms and 1790 -> 320
    ms (982 -> 243 MB), a poisoned first chunk kept like any other; ten poisoned keys
    spread one per million rows 2240 -> 1100 ms (967 -> 467 MB), ten chunks
    kept whole. Splitting a kept chunk by row, so only rows with a poisoned
    key take the poison path, would close that gap; left for a workload
    that needs it.
- [x] Route REPL scalar reads, defaults, binding reads and related AST
  shortcuts through shared lowering and IR execution. Share fallback syntax
  and type validation. Evaluate only the chosen fallback. Test statement
  execution, whole-script planning and generated code against each other.
  - Every `scalar()` read in a scalar expression is a source of one
    `DeferredScalarBinding` (`parser::lower_scalar_reads`), wherever it sits.
  - `runtime::evaluate_with_scalar_sources` evaluates a read only where the
    expression reaches it (`case` arms, `&&` / `||`, `coalesce`,
    `fill_null`); an unreached read stands as its column's typed null.
    Interpreter, REPL and compiled code all call it.
  - The REPL's own `scalar()` evaluation is gone. An expression that also
    calls a user function, an extern or a model accessor still runs on the
    REPL's walker, and its `case` returns the chosen arm's value without the
    arms' common type: moving those calls onto the shared path is open.
  - Compiled programs give a final scalar statement's value
    (`ScalarBindingSet::statements`).
  - Tests: parity `scalar_read_*` cases with injection, effect cases
    `scalar_statement_*`, the REPL statement path against whole-script, and
    emitter tests.
- [x] Remove legacy adapters, hidden columns, policy flags, backwards
  correctness logic and redundant backend decisions. Keep the forward
  reference configuration and differential tests in CI.
  Inventory 2026-12-16 (`ibex_compile --poison-literals` over the parity
  corpus, the pass's legacy branch traced): 110 join decisions, AsTimeframe
  18, Ascribe 3, Melt, Map and one guarded update reading other rows. The
  backwards `mark` (`Allowed`, `MarkState`) still decides three things:
  - [x] Operators without a forward rule (AsTimeframe, Ascribe, Melt, Dcast,
    Map, Columns, the matrix operators, Model, ExternCall, Stream, a keyless
    order or top-k, a guarded update reading other rows, a guarded or tuple
    `window` update) take `allowed_of`, which for them is "nothing": give
    them that as their forward rule (every column their input may hold
    poisoned is collected just before them), with no consumer lookup.
    Same outcomes: the generated code of every parity case, with and
    without `--poison-literals`, is byte-identical.
  - [x] Scans and literals: `mark`'s allowance was already overwritten by
    `settle` ("pass everything"), so it only told a marked source from an
    unmarked one, and `interpret` collected an unmarked scan's poisoned
    columns before running. Gone: `interpret` marks a copy of the plan with
    every poisoned bound column as a source, so a column is collected where
    it is read, marked plan or not; a literal keeps one flag, whether a pass
    marked it (`ConstructNode::passes_poison`). Generated code unchanged.
  - [x] Joins read their consumers (`consumer_allowed`,
    `row_poison_allowed`, `set_collect_row_poison`): whether a left, semi
    or anti join's carried left key is collected under it, and whether row
    poison is collected at its output. Decide both from the join's kind
    alone, and let consumers' own reads collect above it.
    Done: below a join only its predicate's reads (per side) and its
    uncarried keys are collected; everything else, carried left keys
    included, goes through and is collected where it is read. The sides
    that take row poison are the join's kind's (`join_takes_row_poison`);
    `settle` already cleared `collect_row_poison`. The corpus's generated
    code is unchanged except one collector's name order, so the common
    workloads are not touched; the difference shows under a consumer with
    no rule of its own (`panic_join_payload_{unmatched,matched}`,
    `panic_join_semi_left_key_unmatched`: the committed pass failed the
    unmatched ones).
  - [x] Delete `mark`, `Allowed`, `MarkState`, `PoisonAllowance`,
    `PoisonPassStats::legacy` and the join's `collect_row_poison`.
    Done: `settle` is the whole pass; a filter's row poison is decided
    there too. With no legacy decision left, the pass statistics went as
    well. The join's `collect_row_poison` was always false after the pass,
    so its runtime and emitter branches, `ops::collect_row_poison` and
    `join_chain`'s flag are gone. Generated code changes only by that flag.
  - [x] Inventory the hidden-column names (`kRowPoisonColumn`,
    `kUnplacedColumn`) and any poison policy in the emitter or `ops::`
    that the plan's collectors make redundant.
    Done. The hidden names are representation, not policy: the row state
    as working columns through a poisoned-key join (`poison_join.cpp`),
    the collectors' names for it (`poison_filter.cpp`), a projection's
    optional names (`required_columns.cpp`), and a statement result's
    final collection (interpreter, REPL). Nothing to remove.
    Policy outside the pass: the `ops::` wrappers that rebuild a node from
    the emitter's arguments decide its carry marks again at run time from
    the table they get (`step_may_see_poison` for grouped/windowed updates
    and windows, `aggregate`'s `carry_poison`/`keys_may_hold_poison`,
    `top_k`'s `carry_poison`) instead of taking the plan's marks.
  - [x] Make the `ops::` wrappers take the plan's carry marks, or show
    that their run-time decision cannot differ from the plan's.
    Done: it could differ. The wrappers looked at poisoned cells only, so
    a top-k over row poison alone (a filter's poisoned decision) did not
    carry it and a kept row that may not exist succeeded in compiled code
    (`panic_top_k_row_poison_kept`). The emitter now passes each node's
    marks; `step_may_see_poison` is gone. Only panic cases' generated code
    changes. Taking the plan's mark over an empty input also exposed a
    carrying global aggregate that gave no row
    (`panic_aggregate_global_empty`), fixed on its own.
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
