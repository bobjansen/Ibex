# Deferred panics in Ibex

**Engine design.** This document describes the semantics and architecture
the engine implements. [SPEC §2.7](../../SPEC.md#27-panic) is the language
reference, and its *Operator contracts* table summarizes what each operator
carries and collects. The examples below are also acceptance criteria for a
new operator, backend or optimization.

A call to `panic("bad price")` records a failed assertion at the point where
a value would have been produced. The query fails when an operation requires
that value or a decision that depends on it. We call the recorded failure
**poison** and the check that raises it **collection**.

A null is a legitimate answer. A poisoned value has no usable answer. A
fallback can replace a null. It cannot turn a failed assertion into a value.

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
  their poison on; a function that cannot carry poison is an implementation
  gap, not a language rule. An extern call collects the poison it reads.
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
- A positional read collects unplaced input. Grouped limits collect their
  grouping keys and top-k collects its sort keys where read. Select rows,
  carry their payload cells, then collect retained row poison. Apply the
  rule per group and in both directions. A fused implementation owes the
  same decisions as the separate operations.
- Row movers use the same mapping for values and metadata. For example,
  `rbind` carries cell poison, row poison and unplaced rows through
  concatenation or a time merge; an unplaced row stays unplaced. `distinct`
  requires the cells it compares.

### Aggregates and windows

An aggregate needs to know which input rows exist. Once membership is
known, each result depends only on the argument cells it reads. A poisoned
price can invalidate a sum without invalidating the row count. The first
non-null value depends on the prefix through that value. `first_null`
reads just the first row. Apply the symmetric rules at the other end.
Order-sensitive aggregates also require known placement.

For `select … by`, a row with an unknown key can contribute to every
group that agrees on its known keys. Poison each affected group's results,
including its count. Also represent a possible group of its own with
uncertain membership, unknown key cells, poisoned results and unknown
placement. A filter on a known key can discard all affected groups.
Whatever reads the results later collects what it reads; the aggregate
never collects its keys on a consumer's behalf.

Grouped updates and resampling require their keys where read. Map aggregate
dependencies back to the affected rows in a grouped update. For shifts,
prefix operations, fills and rolling windows, use the actual source offset,
prefix, fill source or frame. An aligned window uses its bucket. Preserve
the distinction between an absent source row and a present null cell.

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

## One contract for planning and execution

A logical operator describes which inputs it requires, over which rows,
and when. The optimizer and the forward analysis share that description.

1. **Lower reads.** Represent required values explicitly, including scalar
   reads, row counts, window sizes, extern arguments, exports and sinks.
   An extern in a conditional arm requires its arguments only on active
   rows. The REPL, interpreter and generated code use the same lowering.
2. **Rewrite under the contracts.** Preserve the rows and expression masks
   seen by every required check. A filter pushed below an aggregate could
   hide uncertain input membership. An unused extern result can still have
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

Exercise injected poison as well as literal panics. Move the affected row
across a limit and a chunk boundary, vary consumers, and check single-site
diagnostics. Measure streaming queries with no possible panic and with
unreached guards separately. Measure rare propagated failures separately
from terminal failures. Stress dense poison and large join fanout for
bounded resource use. See [the measurement guide](../../MEASURING.md).
