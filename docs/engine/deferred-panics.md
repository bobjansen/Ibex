# Deferred panics in Ibex

**Design target.** This document defines the behavior and architecture
that every backend should satisfy. [SPEC §2.7](../../SPEC.md#27-panic) is the language
reference, and its *Operator contracts* table summarizes what each operator
carries and collects. The examples below are also acceptance criteria for a
new operator, backend or optimization.

A call to `panic("bad price")` records a failed assertion at the point where
a value would have been produced. The query fails when an operation requires
that value or a decision that depends on it. We call the recorded failure
**poison** and the check that raises it **collection**.

A null is a legitimate answer. A poisoned value has no usable answer. A
fallback can replace a null. It cannot turn a failed assertion into a value.

**Plan independence.** Disabling every optional optimization may slow a
query down. It must preserve values, nulls, row membership, specified order,
effects and whether the query succeeds.

## Read the query from left to right

Use this binding for each example independently.

```ibex
let t = Table { x = [1, 2, 3] };
let s = t[update {
    y = case { x == 2 => panic("bad"), else => x }
}];
```

All three rows exist and their order is known. Only the second cell of
`y` is poisoned. Binding the table leaves that cell available for later
reads. Each read has its own outcome.

| Query | Outcome | Reason |
|---|---|---|
| `s[select x]` | 1, 2, 3 | The projection drops the affected column. |
| `s[filter x != 2][select y]` | 1, 3 | The filter drops the affected row. |
| `s[select { n = count() }]` | 3 | Counting rows needs no value of `y`. |
| `s[select { z = coalesce(y, 0) }]` | Fails | Choosing a fallback requires knowing whether `y` is null. |
| `s[filter x != 2 && y > 0][select { n = count() }]` | 2 | For the second row, false decides the conjunction. |
| `s[filter y > 0][select x]` | Fails | Dropping `y` leaves the second row's membership unresolved. |
| `s[order y][select { n = count() }]` | 3 | The rows exist. Counting them is independent of order. |
| `s[order y][head 1]` | Fails | The second row could sort first. |

### Why skipping work is insufficient

An optimizer could make `s[filter x != 2][select y]` succeed by moving the
filter before the update. The same query must succeed if the engine has
already computed all three cells of `y`. The filter then discards the
recorded failure along with row 2.

Consider a running total, where removing an earlier row can change a later
answer. These queries use the same `s` as above.

| Query | Outcome | Reason |
|---|---|---|
| `s[update { r = cumsum(y) }][filter x == 1][select r]` | 1 | The first prefix ends before the failed assertion. |
| `s[update { r = cumsum(y) }][filter x == 3][select r]` | Fails | The third prefix includes the poisoned cell even though the filter drops row 2. |

This guarantee applies to deferred panics. An exception thrown by an
opaque extern has no such representation. The call also collects poisoned
arguments on the rows that reach it.

### Why a limit can force a panic

Consider two possible answers to the second row's predicate in this query.

```ibex
s[filter y > 0][order x, head 2][filter x == 3];
```

| If the second row… | After the first filter (x) | First two by x | After the last filter |
|---|---|---|---|
| qualifies | 1, 2, 3 | 1, 2 | empty |
| does not qualify | 1, 3 | 1, 3 | 3 |

The last filter would discard row 2 in either case. Its presence still
determines whether row 3 gets a slot. The limit therefore collects uncertain
membership **among the rows it keeps**, before the last filter runs. With
`head 1`, row 1 gets the only slot in either case and the final result is
empty. With `head 0`, no membership decision is required.

The table explains the rule. The engine applies the limit once. It need not
execute both branches of this example. Collection is a local obligation even if a
later operation would discard the entire result.

## Three independent kinds of uncertainty

| State | What is unknown? | What carries it? |
|---|---|---|
| Cell poison | The value of one field in one row | Column metadata indexed by row |
| Row poison | Whether a candidate row belongs in the table | Table or chunk metadata indexed by row |
| Unplaced row | Where an existing or possible row belongs in the order | A separate set in the same table or chunk |

A row can have all three. For example, an unknown grouping key can give
rise to a possible group with an unknown key and no known position.
Projecting away the key removes just the cell dependency. A filter on a
known field can still discard the entire candidate.

An operator **carries** uncertainty when it can represent its effect on
the output. It **discards** uncertainty when that dependency disappears.
It **collects** at the first required decision for which its contract has
no representation. Each operator defines those decisions for its own inputs.
Adding a consumer cannot change how a producer evaluates a row.

## Operator contracts

### Expressions and row selection

- Evaluate dependencies on the rows that use them. A false conjunct or a
  true disjunct resolves the predicate in either evaluation order. Only the
  chosen `case` arm contributes its value. `coalesce` stops at the first
  present value, and `fill_null` reads its fallback only where its value is
  null. A poisoned argument reached before that decision poisons it. Every
  other pure row-local function depends on all its arguments and passes
  their poison on. An extern call collects the poison it reads.
- A row-local update preserves membership and position. A guarded update
  preserves the previous cell on rows the guard excludes. A filter drops
  false and null decisions, keeps true ones, and marks unresolved decisions
  as row poison. A subsequent true decision preserves prior uncertainty.
- Projection and rename preserve row state and track cells by column
  identity. A table binding or function argument holds the state for each
  read. `scalar(table, column)` checks the row decision and the requested
  column. Its default applies to an empty table. Validate the default's
  type independently of the data and evaluate it only when needed.

### Order and position

- A sort places rows with unknown sort keys first in input order and marks
  them unplaced. Sort the remaining rows normally. A later sort preserves
  uncertainty about ties. An independent filter may remove unplaced rows.
- A positional read collects unplaced input. An update, grouped or
  guarded, keeps a row unplaced unless a stage or residue of its guard or
  fields depends on row order (`first`, `last`, ordered and rolling calls,
  `rank`, an opaque call); that one collects it on entry. Each kind of
  uncertainty is decided on its own: an order-independent aggregate carries
  a row that may be missing and keeps an unplaced row unplaced. Grouped limits collect their
  grouping keys and top-k collects its sort keys where read. Select rows,
  carry their payload cells, then collect retained row poison. Apply the
  rule per group and in both directions. A fused implementation owes the
  same decisions as the separate operations.
- Row movers use the same mapping for values and metadata. For example,
  `rbind` carries cell poison, row poison and unplaced rows through
  concatenation or a time merge; an unplaced row stays unplaced. `distinct`
  requires the cells it compares.

### Aggregates and windows

Track dependencies per result. A poisoned price can invalidate a sum
without invalidating the row count. An uncertain row can affect a group's
sum even if its price is known. Carry that uncertainty into the affected
results. Other groups can still have definite answers.

For `first`, walk from the front until the first present argument. A
poisoned cell encountered on the way makes the answer unknown. Skip a
known null even if the row might be absent. If the chosen row might be
absent, other rows cannot rely on its value. On that row itself, if it
exists, the choice is definite. `first_null` reads only the first row,
including a null. Apply the symmetric rules to `last` and `last_null`.
Order-sensitive aggregates require known placement.

For `select … by`, a row with an unknown key can contribute to every
group that agrees on its known keys. Poison each affected group's results,
including its count. Also represent a possible group of its own with
uncertain membership, unknown key cells, poisoned results and unknown
placement. A filter on a known key can discard all affected groups.
Whatever reads the results later collects what it reads; the aggregate
never collects its keys on a consumer's behalf.

Grouped updates and resampling require their keys where read. Map aggregate
dependencies back to the affected rows in a grouped update. Keep each
row's own membership uncertainty even when its result cell is definite.

### Ordered calls and uncertain rows

Within each group, distinguish an unknown argument from an input row
that might be missing. Order-dependent reads collect unplaced input.

| Call | Poisoned argument | Row that might be missing |
|---|---|---|
| `lag`, `lead` | Poison the destination that reads the cell. | Poison destinations whose source could shift or become the default. An offset already beyond the group stays beyond it. |
| `cumsum`, `cumprod` | Poison the prefix ending here and every later prefix. | Later prefixes depend on the row's presence. |
| `fill_forward`, `fill_backward` | Poison the cell and the nulls it would fill up to the next present value in the fill direction. | A possible fill source makes the nulls it would fill uncertain. A known null supplies nothing. |
| Rolling or aligned window | Poison results whose frame or bucket reads the cell. | Results whose frame or bucket includes the uncertain row can lose a contributor. A fixed-size frame may also gain a replacement. |

For example, after `s[filter y > 0]`, row 2 might be missing. At row 3,
`lag(x, 1, default = 0)` could read 2 or 1. In contrast,
`lag(x, 4, default = 0)` returns 0 either way. The row at `x == 2` still
carries its own membership uncertainty in both cases.

### Joins

Gather payload dependencies from the input rows that produced each output.
Inner joins can carry uncertain membership from either side. Left, right,
semi, anti and asof joins carry it on the preserved side. A discarded row
takes its uncertainty with it.

For plain equijoins eligible under SPEC §2.7, an unknown key on a carried
side admits every distinct opposite key compatible with the known components.
Null keys never match. Preserve actual duplicate matches.

| Join | Effect of a possibly matching key |
|---|---|
| Inner | Emit possible matches. Two compatible unknown keys produce an unplaced possible pair with unresolved cells still poisoned. |
| Left | Include the unmatched alternative. It is certain if no match is possible. |
| Semi | Keep one uncertain row if a match is possible, otherwise none. |
| Anti | Keep one row, uncertain only if a match is possible. |

Collect other join keys and predicate inputs where the join reads them.
Bound candidate work and storage, accounting for duplicates and pairs of
unknown keys. Process large expansions in batches while preserving order
and multiplicity. Resource exhaustion has its own diagnostic. A memory
budget cannot establish that an assertion failed.

## Expression evaluation and execution scope

An `ExecutionScope` fixes group membership from the input when the operator
starts. Reuse it across stages and passes. Overwriting a grouping key
cannot move a row to another group midway through an update. Ordinary
update fields read the values left by earlier fields. A guarded update's
fields all read the input as it arrived.

The planner and executor share one description of the rows each call
reads. Decompose an expression into stages in dependency order and the
row-local expression that uses their results. For example, compute the
group rank in `rank(x) > 1` before comparing it with 1. A temporary column
must preserve the value, validity and poison of the expression it replaces.
A stage can produce poison even when every input column is clean.

Each stage, and the row-local rest, carries or collects poison by its own
rule. A stage without a carrying rule (`rank`) collects what it reads,
traced through the stages it reads, before the operator. It does not make
an independent stage collect: in `rank(x) + sum(case { x == 2 =>
panic("p"), else => x })` the sum's poison still carries, and a filter
that drops its group never raises it. The same holds part by part in a
filter predicate.

A part that reads a column an earlier field of the same update wrote
cannot have that column collected below the operator. Its field instead
carries `collect_first`: the runtime runs the fields before it, collects
those columns with a real collector, and then runs the rest. The groups and
window frames are still the ones decided on entering the update. The
earlier field carries its poison until the collection, so a value it masks
(`case { x == 2 => 0, else => z }` over a poisoned `z`) never fails.

The pass tracks what may hold poison as a `PoisonState`: the columns it
can name, the row state, and `any_column` for columns it cannot name. A
guarded `update = expr` whose source's columns the plan does not state
sets `any_column` when its guard may be undecided, since each column it
assigns is poisoned on those rows. A projection resolves it into the
columns it keeps, a join passes it on, and an operator with no rule of its
own collects every column (`CollectPoisonNode::every_column`), not the row
state. It is an analysis property, never a column: imprecision costs
collectors and carrying routes over clean data, never a different result,
so a known schema only makes the plan cheaper.

- In a filter, compute ordered calls over the filter's input before
  deciding which rows survive. Chunk boundaries cannot restart a prefix
  or change a neighbour.
- In a guarded update, calls in the guard and fields see their full
  group. Evaluate the remaining row-local assignments only on matching
  rows. Rejected rows keep their old cells or receive null for a new
  column. An undecidable guard poisons the assigned cells.
- In a window, evaluate each call in its specified frame. A call that
  uses the enclosing window must wait until that frame is available.

### Where a guard protects an assertion

Under SPEC §2.7, a guarded update carries what it reads, with `by` or
without. Its staged calls carry incoming cell poison and uncertain
membership as a grouped update does: into the rows whose group, frame,
offset or prefix reads them. The row-local rest then carries them as a
row-local update does. A panic created *inside* the update follows the
same dependencies. Only a guarded update that reads other rows through a
call no stage describes (an extern) collects everything on entry. A call
without a carrying rule (`rank`) collects the uncertain rows it reads.

```ibex
let u = Table { g = [1, 1, 2], x = [1, 2, 4] };
u[where x > 1 update {
    s = sum(case { x == 1 => panic("p"), else => x })
}, by g][filter g == 2][select { x, s }];
```

The guard rejects row 1 for assignment. The sum still reads it, so row 2
receives a poisoned sum. The filter drops group 1 and the result is
`x = [4], s = [4]`. Keeping row 2 and reading its sum raises `panic: p`.
Moving the assertion outside the sum into a row-local assignment arm
guarded by `x == 1` makes it unreachable.

## One contract for planning and execution

A logical operator describes which inputs it requires, over which rows,
and when. The optimizer and the forward analysis share that description.

1. **Lower reads.** Represent required values explicitly, including scalar
   reads, row counts, window sizes, extern arguments, exports and sinks.
   An extern in a conditional arm requires its arguments only on active
   rows. The REPL, interpreter and generated code use the same lowering.
2. **Rewrite under the contracts.** Preserve the rows and expression masks
   seen by every required check. Moving a filter before a running total
   can change which rows contribute to a prefix. An unused extern result can still have
   a required argument check. These obligations exist before the compiler
   inserts any collector nodes.
3. **Analyze forwards after rewriting.** Start from source guarantees and
   bound state. For each operator, derive possible output poison from its
   arguments and child states. Insert explicit `CollectPoisonNode` checks
   before required inputs, at masked reads or after row selection. Unknown
   sources require conservative facts. Runtime checks inspect actual sites.
4. **Execute the plan.** Only collectors raise deferred panics. A result
   collector checks remaining observable state even with display disabled.
   A collector reports the first affected value in result order across
   chunks. Different plans may expose different sites when several fail.
   They must agree on success or failure.
5. **Keep backwards analysis optional.** Prune dead work and omit metadata
   when proven safe. Keep collector dependencies live. No backwards
   optimization may add or advance a required check.

For the limit example, the logical checks survive fusion and plan binding.

```text
Filter(y > 0) → TopK(x, 2) → CollectPoison(rows)
             → Filter(x == 3) → CollectPoison(result)
```

Backends execute these obligations directly. They need no consumer-specific
flags or separate rules to reconstruct which checks belong to a bound plan.

## The common case

**Assume assertions are frequent and failures are rare.** A streaming query
with data-dependent guards that never fire is the primary performance case.
Keep the ordinary kernels and streaming path available. Allocate sparse
site metadata on first use. A possible panic alone should require no dense
mask, row-ID column, per-row message lookup, extra scan or materialization.

Use typed optional row state on both chunks and tables. Share gather,
slice, rebase, concatenate and merge operations. Preserve sites across
chunk boundaries, parallel merges and the lifetime of bound tables.
A plain kernel can operate on null placeholders when the mapping of rows
and dependencies remains valid. Predicates, keys and frames need their own
rules wherever a placeholder would change that mapping.

## How to check an implementation

Compare each backend with the forward reference with both plan rewrites
and optional poison optimizations disabled. Toggle each independently and
then together. In this repository the reference is
`IBEX_POISON_OPTIMIZATIONS=0` (no runtime fast paths, and every source
treated as possibly poisoned) with `PARITY_COMPILED_REWRITES=0
PARITY_INTERPRETER_REWRITES=0` (`tests/parity/cases/README.md`). Compare schema, order where specified, values, nulls,
effects and failure kind. Keep independent expected outcomes like the ones
above. Agreement between two implementations alone cannot establish the rule.

Compare equivalent expressions within the same collection boundaries.
Check `first(1)` against `first(1 + 0)`, a nested call against an explicit
temporary, and a grouped guard against its hand-computed result. Include
typed nulls, uncertain endpoints, and cell and row poison both separately
and together. Pair each example that discards a failure with one that
observes it. Repeat ordered reads with one-row chunks.

Exercise injected poison as well as literal panics. Move the affected row
across a limit and a chunk boundary, vary consumers, and check single-site
diagnostics. Measure streaming queries with no possible panic and with
unreached guards separately. Measure rare propagated failures separately
from terminal failures. Stress dense poison and large join fanout for
bounded resource use. See [the measurement guide](../../MEASURING.md).
