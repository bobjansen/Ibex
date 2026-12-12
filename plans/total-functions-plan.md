# Total functions: `default =`, `panic(...)` and proofs

**Status: proposal, 2026-12-10; open questions answered the same day (see
"Decisions"). Nothing implemented.** Written while designing
list columns (`plans/list-columns-plan.md` on branch
`claude/confident-fermi-5du1wq`), whose `list_first` / `list_min` / `get`
raised the question for every partial function. The list work waits on this
plan.

## Why

Ibex aims to make a query that type-checks run without a runtime error, much
as a SQL query rarely fails once it plans. Today Ibex keeps that promise in a
way that costs correctness: a function with no answer for some input quietly
returns something else.

- `min(x)` over an empty or all-null group, `first(x)` over an all-null group,
  `std(x)` with fewer than 2 values and an ungrouped aggregate over no rows
  all return **null**. The null then spreads: `sum(x) / count()` is null, a
  `filter` on it drops the row, an `extern` argument rejects it at runtime.
- `lag(x, n)` in `update` returns **the type's zero** (0, `""`, epoch) when the
  offset runs out (SPEC §window functions). That is a plausible-looking wrong
  value, which is worse than null.
- `x / 0` is ±inf and `0 / 0`, `log(-1)` and `sqrt(-1)` are NaN, by IEEE 754.

None of these is a bug: each matches SQL or Polars. The cost is that the user
never decided what an empty group should mean. They find out from a null,
zero or NaN that appears several operators later, or never.

The proposal: every partial function either **is proved total** for the input
it gets, or **states its fallback** at the call. The fallback is a value, an
explicit `null`, or `panic("...")`, an escape hatch for users who know
something the compiler does not, or who would rather the job fail.

## Inventory

Each class needs a different treatment.

### A. Partial functions that answer null (or a zero) today

| Function | Has no answer when | Today |
|---|---|---|
| `sum`, `min`, `max`, `sql_min`, `sql_max`, `mean`, `median`, `quantile` | no non-null value in the group | null |
| `first`, `last` | no non-null value | null |
| `first_null`, `last_null` | empty group | null (a null *element* is an answer) |
| `std`, `skew`, `kurtosis` | fewer than 2 (or 3, 4) non-null values | null |
| `cov`, `corr` | fewer than 2 complete pairs; `corr`: a constant side | null |
| `corr_or_nan` | as `corr` | NaN, or null without a complete pair |
| `ewma` | no non-null value | null |
| any of the above, ungrouped | input has no rows | null (SPEC "Empty input") |
| `lag`, `lead` in `update` | offset past the frame edge | **type's zero** |
| `lag`, `lead` in `filter` | as above | null (comparison does not match) |
| `rolling_mean`/`min`/`max`/... | no value in the window | null |
| `rolling_std` | fewer than 2 rows in the window | **0.0** |
| `rolling_ewma` | no non-null value in the window | null |
| list plan: `list_first`, `list_last`, `list_min`, `list_max`, `get(xs, i)` | empty list, index out of range | null (as proposed) |

`count`, `count_distinct` and `count()` are total and stay as they are.
(`sum` was not: SPEC §3 gave null for a group with no valid observations.
Since 2026-12-12 it is total: 0 over no values; see step 4b.)

### B. IEEE special values

| Function | Special case | Today |
|---|---|---|
| `x / y` (Float64 result) | `y == 0` | ±inf, NaN |
| `log(x)` | `x <= 0` | -inf, NaN |
| `sqrt(x)` | `x < 0` | NaN |
| `x % y`, `floordiv`, `floormod` (Int64) | `y == 0` | **0** (SPEC ~553, the "safe-arithmetic rule"); becomes **null** (decided) |

The float cases are total in IEEE arithmetic and stay so: making `/` require a
proof would make arithmetic unusable. NaN and ±inf are answers and valid
floats, so they never need a default. The integer zero-divisor rule is a
silent zero like `lag`'s, and gets the same fix: it returns null (as Polars
does), made in migration step 1 together with `lag` and `rolling_std`. A
strict form is available through `panic` in a `case` (below). Lint warnings
on unproved divisors are deferred to a future `strict` mode.

### C. Existing runtime errors

These already fail loudly; the plan does not change them, but `panic` gives the
same failure a user-chosen message, and several gain a total spelling:

| Error | SPEC | Total spelling, if any |
|---|---|---|
| `Int64(3.9)`: Float to Int, value not whole | ~486 | `Int64(trunc(x))`; possibly `Int64(x, default = ...)` |
| String to Int/Float parse failure | ~494 | `Int64(s, default = ...)` (same shape as A) |
| decimal overflow past 38 digits | ~460 | none (stays an error) |
| `scalar(t, c)` on a table without exactly 1 row | ~4415 | `scalar(t, c, default = ...)` for 0 rows; >1 stays an error |
| negative `n` in `head`/`tail` | ~1940, ~1969 | none needed: a proved non-negative `n` already avoids it |
| null where a value is required (row counts, window size, extern argument) | ~2949 | `coalesce` already does this |
| `rename` of a missing column, mixed `map` field types | ~1831, ~1781 | compile-time where the schema is known |
| `fs::list` on a missing directory | ~4316 | I/O; out of scope |

The parse/cast row is the one most worth adding in v1: it has the same shape
as class A, and a CSV string column is where it bites.

## Design

### "No answer" is not "null input"

`default` covers only the cases where the function has no answer: an empty
group, an all-null group (for functions that skip nulls), too few values for a
statistic, an offset past the edge, an index past the end. It does **not**
replace null propagation:

- `min(x, default = 0)`: never null. An all-null group has no answer, so it
  takes the default.
- `first_null(x, default = 0)`: null when the first row's `x` is null
  (an answer), and 0 for an empty group (no answer).
- `lag(x, 1, default = 0)`: null where the previous row's `x` is null, and 0
  on the first row.

So a function with a value `default` is Nullability::Never exactly when its
answer cannot be null. For the null-skipping aggregates that is always the
case.

### `default =`

A named argument on every function in class A (and the casts in class C).
Its value is one of:

1. **A constant of the result type**: `min(x, default = 0)`,
   `std(r, default = 0.0)`, `lag(p, 1, default = 0.0)`. In v1 the default
   must be constant: a literal, a scalar, or a constant expression of them,
   evaluated once. Defaults that vary per group or row (group keys, other
   aggregates, the current row's columns, as in `lag(p, 1, default = p)`)
   are a later extension; until then `coalesce(lag(p, 1, default = null), p)`
   spells the per-row case.
2. **`null`**, which keeps today's semantics and says so:
   `min(x, default = null)`. The result is Maybe-null. This is the spelling
   the Polars engine and any SQL-facing frontend generate, since those
   semantics are their contract.
3. **`panic("message")`**, which fails the query when this call has no answer
   (below).

A plain built-in currently cannot take named arguments; `rank` and `rep`
already document their own (SPEC §10), so `default` becomes one more
documented exception, accepted on every function in class A. `default` is
not a keyword (only C++ code uses it); it stays an argument name.

Typing: the default must have the function's result type, with the usual
widening (an `Int64` literal for a `Float64` result is fine). `panic(...)` has
the bottom type and fits any slot.

### `panic("message")`

A built-in expression of the bottom type. When evaluated, it raises a runtime
error and does not return. It is allowed:

- as the value of `default =`;
- as a `case` arm, including `else`:
  `case { y == 0 => panic("zero divisor"), else => x / y }`. This also gives a
  strict division without a new operator;
- as the last argument of `coalesce`: `coalesce(x, panic("x missing"))`.

Phase 1 accepts exactly these two places (plus `default =` once it exists).
Like `NULL`, `panic` takes its type from the other alternatives, and in other
positions (`abs(panic(..))`, a bare `update { y = panic(..) }`) there is none to
take, so they are type errors.

When a `panic` fails the query is defined under "Poison values" below:
evaluating one yields a poisoned value, and the query fails only when a
poisoned value is collected.

The error message the user sees adds context to theirs: the function, the
output column and the operator, then the group key values (grouped) or row
index (row-wise). For example: `panic: "first element expected" in
list_first(xs) for column 'head', group (sym = "ABC")`. v1 takes a string
literal message only. Formatting values into it
(`panic("no price for {sym}")`) is wanted but not required for v1.

The name is `panic` rather than `err`: Ibex has no error handling, so the
call cannot be caught, and `panic` says so.

### When `default` is required

The rule: **a call to a class-A function must have `default =` unless the
compiler proves the no-answer case cannot occur.** The proof rules are
therefore part of the language, not an optimization: they go into SPEC, and
they can only be strengthened (a stronger rule accepts more programs; a
weaker one would break programs). A rejected call gets a compile error that
names the missing fact and suggests both the `default` and a way to establish
the fact:

```
error: min(px) may have no answer: px may be null in every row of a group
  help: add `default = <value>`, `default = null` or `default = panic("...")`
  help: or filter first: `filter !is_null(px)`
```

The facts and where they come from:

| Fact | Source today | Makes total |
|---|---|---|
| column is Never null | `src/ir/nullability.cpp`: literals, `coalesce`, `is_null`, null-rejecting `filter` predicates (`!is_null(x)`, `x > 0`), inner join keys | null-skipping aggregates, **when the group is non-empty** |
| group is non-empty | every group produced by `by` has ≥ 1 row, by construction | together with Never-null: `min`, `max`, `first`, `last`, `mean`, `median`, `quantile`, `ewma`, `first_null`, `last_null` |
| input has ≥ 1 row | **new**: a lower-bound row count proof (see below) | ungrouped versions of the above |
| ≥ k values per group | **new, mostly unprovable**; at most from literal tables or `filter count() >= k`-style group filters | `std`, `cov`, `corr`, `skew`, `kurtosis` |
| list length ≥ 1, elements Never null | list plan: `list_min_length` and `list_elements` facts | `list_first`, `list_last`, `list_min`, `list_max`, `get(xs, 0)` |
| constant offset at frame start | none; always unprovable | `lag`/`lead` need `default`, except in a filter (below) |

Consequences worth stating up front:

- **A grouped aggregate of a Never-null column needs no default.** This is
  the common case once a source column is filtered or coalesced, and the
  reason the rule is livable.
- **A source column is Maybe-null.** The nullability rule is "Never means an
  operator's definition rules nulls out, never that a source promised it", and
  this plan keeps it. So `min(px), by sym` straight off a CSV needs either a
  `default` or a `filter !is_null(px)`. That is deliberate: the CSV can contain
  an empty field tomorrow.
- **`std`/`cov`/`corr` and `lag`/`lead` will almost always need a
  default.** That is acceptable: these are the functions whose empty case is
  most often wrong today (`rolling_std` returns 0.0; `lag` returns 0).
- **Ungrouped aggregates need a row lower bound.** `src/ir/cardinality.cpp`
  only estimates. A new, small analysis would give a sound lower bound: ≥ 1
  for an ungrouped aggregate's output, a non-empty literal table or `rep`,
  carried through row-preserving operators (`update`, `order`, a left join's
  left side). A `filter` resets it to 0. So ungrouped `min(x)` over a scanned
  table will need a default, which matches SQL's real behaviour (`SELECT
  min(x) FROM t` is NULL on an empty table).

### Partial functions inside `filter`

A `filter` already has a total meaning for null: a row whose predicate is
null does not match. So the documented `filter num == lag(num, 1)` is total
today: the first row has no previous row and is not kept.

That reading is only obvious when the null cannot be flipped. Under `!` or
`||`, SQL's three-valued logic makes the outcome hard to predict:
`filter !(num == lag(num, 1))` also drops the first row, which a reader who
wanted "rows that changed" may not expect.

Rule (proposed): a call needs no `default` when its value is a direct operand
of a comparison, and that comparison is a top-level conjunct of a `filter`
predicate (joined only by `&&`, with no `!`, `||` or `case` above it). There,
"no answer" means "the row does not match". Everywhere else, including under
`!` or `||` inside a filter, the usual requirement applies. The check is
syntactic and cheap. It covers every class-A function, not only `lag`, so
`filter list_first(xs) > 0` needs no default either.

### Optimizer and parity

Under poison semantics the result, success or failure, is a property of the
query and not of the plan, so the optimizer needs no `panic` barriers (see
"What happens to phase 1's optimizer barriers" below). `ibex_compile` must
fail with the same panic for the same input; the parity suite has cases that
must fail (`tests/parity/cases/<name>.fails`).

### Polars engine and other frontends

Frontends that promise Polars or SQL semantics emit `default = null` (or
`default = NaN` where Polars gives NaN), so their behaviour does not change
and they never hit the requirement. The rule applies to Ibex surface syntax
only.

## Poison values: when a `panic` fires

**Decided 2026-12-10, replacing phase 1's eager rule.** Phase 1 failed the
query as soon as any row *reached* a `panic`, and blocked the optimizer
rewrites that would change which rows reach one. That rejects valid
programs: `t[update { r = case { x == 2 => panic(..), .. } }][filter x != 2]`
fails although no row with `x == 2` is in the result, and whether such a
program fails depends on which rewrites ran. Option 1 of the discussion
(fire only for rows that reach the result, rows dropped later unspecified)
kept that dependency. Lazy thunks (Haskell-style) were rejected as well:
they defer *evaluation*, and Ibex's kernels evaluate whole columns.

The rule: **`panic("m")` does not fail anything when evaluated. It yields a
poisoned value. Poison propagates through every computation whose result
depends on it, and the query fails only when a poisoned value is
collected.** A poisoned value that is filtered away, projected away, or not
needed by an aggregate never fails the query. The result is a property of
the query, not of the plan, so every rewrite that is valid for nulls is
valid again.

### Storage

A poisoned cell is stored as a **null** (validity bit cleared) **plus** an
entry in a sparse side table:

```cpp
// include/ibex/runtime/poison.hpp
struct PoisonSet {                  // immutable once built; shared, like a Column
    std::vector<std::uint32_t> rows;   // ascending, unique, chunk-local row index
    std::vector<std::uint16_t> sites;  // parallel to rows: which panic
};
using PoisonPtr = std::shared_ptr<const PoisonSet>;  // nullptr: no poison
```

- It sits beside `validity` in `ColumnEntry`, `ComputedColumn` and
  `ColResult` (with the same `offset` rule as `ColResult::validity`). A
  `Chunk` also carries a **row poison** set for rows whose *membership* is
  poisoned (below).
- `sites` index a per-query **panic site table** built at lowering: message,
  operator, output column, source position. Every `panic` call in the IR
  gets a site id (`CallExpr` carries it as a literal argument), so the site
  is 2 bytes per poisoned row and messages are never copied.
- Invariant: **every poisoned row is also null** in the column's validity. A
  kernel that has not learned about poison therefore never reads a
  poisoned payload; it sees a null. That is the safe failure for *reading*,
  but it is exactly the silent failure for *propagation* (the poison is
  lost and the row becomes an ordinary null), which is what the test
  strategy below targets.
- Cost when nothing is poisoned: one null-pointer check per column per
  kernel dispatch, nothing per row. Poison is rare, so it is sparse; a
  dense second bitmap would cost memory on every poisoned column for no
  gain.
- Not considered further: a sentinel in the payload (Int64, Bool and
  Decimal have no spare bit pattern; only Float64 could use a NaN payload).

### One type so kernels do not handle poison by hand

Validity already flows through about 1,500 sites in 53 runtime files. Poison
must follow it through all of them, so it rides in the same value:

```cpp
struct Nullness {                          // replaces std::optional<ValidityBitmap>
    std::optional<ValidityBitmap> validity;
    PoisonPtr poison;                      // poisoned rows ⊆ null rows
};
```

Step 0 of the work is a mechanical refactor that replaces
`std::optional<ValidityBitmap>` in `ColumnEntry`, `ComputedColumn`,
`ColResult` and `Chunk` by `Nullness`, with no poison yet. After it, every
helper that moves validity moves poison too, because the signatures force
it:

| Helper (`poison.hpp` / existing) | Poison rule |
|---|---|
| `gather(Nullness, Selection)` (was `gather_validity`, `kernel_gather.hpp`) | remap rows through the selection; rows not selected drop their poison |
| `slice(Nullness, RowRange)` (was `morsel.hpp` `gather_validity`) | keep rows in range, rebase |
| `append(Nullness&, prev_rows, const Nullness&, rows)` (was `materialize_append_validity`) | concatenate, offset by `prev_rows` |
| `merge_propagating(span<const Nullness*>)` (was `merge_validity`) | null if any input null; poisoned if any input poisoned, site of the **leftmost** poisoned input (deterministic) |
| `poison_of(row)`, `any_poison()` | queries for the few hand-written kernels |
| `fire_if_poisoned(const Nullness&, Collector)` | the one place that turns poison into the error |

A CI lint (like the existing clang-tidy gate) forbids
`std::optional<ValidityBitmap>` outside `poison.hpp`, so new code cannot
build a column that silently drops poison.

**Kernels keep running; poison is a sparse post-pass.** Because a poisoned
cell is a null, every existing kernel, fast or generic, already computes the
right thing for every *other* row and never reads the poisoned payload (it is
the same zero stand-in a null stores). So no kernel hands off to a slower
path. Each kernel runs unchanged, and the poison of its output is computed
afterwards from the inputs' sparse poison sets, touching only poisoned rows.
When no input carries poison (the normal case) the post-pass is a pointer
check. Five rules cover everything; the right one is attached at the call
site (registry entry, operator), so a kernel body never mentions poison:

| Rule | Output poison | Kernel output at poisoned rows | Applies to |
|---|---|---|---|
| **P1 propagate** | union of the inputs' poison (leftmost site wins) | already null, nothing to fix | row-local scalars that propagate nulls (`NullBehavior::Propagates`), fused numeric trees, row movers |
| **P2 three-valued** | input poison **∩ output nulls** | already right: `false && NULL` is `false` | `&&`, `\|\|`, `!` |
| **P3 null-inspecting** | per-function rule on the poisoned rows only; those rows are overwritten with null + poison | wrong (computed as if absent), overwritten | `is_null`/`is_not_null`, `coalesce`, `fill_null`, `case` conditions, `count(x)`, `fill_forward`/`fill_backward`, `first_null`/`last_null` |
| **P4 selecting** | the poison of the alternative each row took, not the union | right for unpoisoned rows | `case` value arms, the arguments of `coalesce`/`fill_null` after the first |
| **P5 spreading** | each poisoned input row poisons the outputs that read it: its group, its window, the rows after it | the value computed without it, overwritten with null + poison | aggregates, windows and transforms |

So P1 and P2 are a set union or intersection and need nothing per kernel.
The real per-function work is P3, P4 and P5, and even there it is a loop
over poisoned rows, never a second kernel:

- **`coalesce(a, b, c)`** (P3 + P4): for a row poisoned in argument *k*,
  the result is poisoned iff arguments 0..k-1 are all null there; the
  kernel's output at that row is overwritten. A poisoned argument after a
  non-null one is never reached and is dropped.
- **`case`** (P3 + P4): a row whose condition is poisoned is overwritten
  with poison; a row poisoned in a value arm keeps it only if it took that
  arm. The direct case plans already hold each condition's mask, which is
  all the post-pass needs.
- **Aggregates** (P5): the kernel skips poisoned rows as nulls; the
  post-pass looks up the group of each poisoned row (re-hashing its key, or
  the row-to-group index where the kernel keeps one) and poisons that
  group's output. In the partitioned hash aggregate the set of poisoned
  groups is part of the partial state and is merged like the rest.
- **`&&` / `||`** (P2), both orders, since evaluation order is not
  observable: `false && P` and `P && false` are `false`; `true || P` and
  `P || true` are `true`, with no poison, so `filter x > 0 || panic(..)`
  keeps every row with `x > 0` and fails only if a row with `x <= 0` (or
  null `x`) is collected. Every other combination (`true && P`,
  `false || P`, `NULL && P` unless the other side is `false`, `!P`) is
  poisoned. This is exactly SQL's three-valued logic with poison in the
  place of `NULL`, which is why the intersection rule is enough: the kernel
  already returns a non-null there.
- **Windows** (P5): `lag`/`lead` shift the poison set; `rolling_*` poison
  the outputs whose window contains a poisoned row; `cumsum`/`cumprod` poison
  every later row of the partition; `fill_forward` poisons the nulls it would
  fill from the poisoned row.

### Propagation, by kind

Ordered by risk: the first two groups are where a kernel that treats poison
as null silently loses it.

**1. Null-absorbing and null-aware scalars** (a poisoned value is *not* null:
its null-ness is unknown too).

| Function | Rule | Code |
|---|---|---|
| `is_null(x)`, `is_not_null(x)`, `x is null` | poisoned where `x` is | `IsNullExpr` in `filter.cpp`, `expr.cpp` |
| `coalesce(a, b, ..)` | per row, scan left to right: a non-null value wins; a poisoned argument poisons the result; a later argument is not needed once one is non-null or poisoned. `coalesce(x, panic(..))` poisons exactly the rows where `x` is null. | `eval_coalesce_column` (`filter.cpp`), `coalesce_kernel` (`expr.cpp`), `try_coalesce_update` and the direct validity plans (`kernel_update.cpp`) |
| `fill_null(x, v)` | as `coalesce(x, v)` | `fill_null_kernel` (`expr.cpp`), `kernel_update.cpp` |
| `null_if_nan`, `null_if_not_finite` | poisoned where `x` is | `float_clean_kernel` (`expr.cpp`) |
| `case { c1 => v1, .., else => e }` | a poisoned condition poisons the row (the arm is unknown); otherwise the taken arm's value, poison included; untaken arms are irrelevant | `eval_case_columns` (`expr.cpp`), `make_direct_case_plan` and `DirectValidityKind::Case` (`kernel_update.cpp`), REPL scalar `case` (`repl.cpp`) |
| `&&`, `\|\|`, `!` | Kleene logic with poison as a third unknown: `false && P` is `false`, `true \|\| P` is `true`, otherwise poisoned. This makes `filter y != 0 && case { y == 0 => panic(..), .. }` succeed, which phase 1 could not. | `compute_mask` (`filter.cpp`), `kernel_filter.cpp` |
| `regex_extract` and other `NullBehavior::Introduces` functions | poisoned where an input is | `expr.cpp` |
| `fill_forward`, `fill_backward` | a poisoned cell is an unknown *value*, so it fills the nulls after (before) it with poison | transform kernels (`expr.cpp`, `update.cpp`) |

**2. Null-skipping aggregates.** A group's result is poisoned when any of
its input rows is poisoned (the aggregate would have to know whether the
row is null, and if not, its value). `count()` reads no value and is never
poisoned by a column; it is poisoned by row poison (below). Later refinement,
not v1: `first`/`last` need only rows up to the one they return.

| Aggregate | Code |
|---|---|
| `sum`, `mean`, `min`, `max`, `sql_min`, `sql_max` | `aggregate.cpp`, `aggregate_chunked.cpp`, `decimal_aggregate.cpp` |
| `count(x)`, `count_distinct` | as above; `hyperloglog.hpp`; IR `null_flag_aggregates.cpp` (rewrites `count(x)` to a sum over a 0/1 flag: the flag of a poisoned row is poisoned) and `count_distinct_reduction.cpp` |
| `std`, `var`, `skew`, `kurtosis` | `welford.hpp` |
| `cov`, `corr` (and `corr_or_nan` until it is removed) | `paired_aggregate.cpp` |
| `median`, `quantile` | `polars_quantile.cpp` |
| `first`, `last`, `first_null`, `last_null` | `ordered_endpoints.cpp` |
| `ewma` | `aggregate.cpp` |
| `default = ..` (phase 2) | `default = panic(..)` poisons the groups with no answer |

Implementation: rule P5 above. The typed hash-aggregate slots run
unchanged. `aggregate_prefilter.cpp` (filter pushed into an aggregate) needs
no change once filters are poison-aware.

**3. Windows and transforms** (output row reads other rows):
`lag`/`lead` (the source row's poison moves with it), `rolling_*` (any
poisoned row in the window), `cumsum`/`cumprod` (every row from the first
poisoned one on), `rank` (poisoned key: see keys below), `ordered_diff`,
`resample`. Code: `window.cpp`, `polars_rolling.cpp`, `rank_window.cpp`,
`ordered_diff.cpp`, transform entries in `expr.cpp`/`update.cpp`.

**4. Row-local scalars** (`NullBehavior::Propagates`): arithmetic,
comparisons (including `__ibex_nan_high_*`), casts, math, string, date and
regex functions, `floordiv`/`floormod`, `round`. Rule P1 (union): no kernel
changes, including the fused ones (`try_fast_update_numeric_expr`,
`unary_math_over_column`, `numeric_cast_kernel`, `like_kernel`,
`string_length_kernel`, `floor_divmod_kernel`); the post-pass is attached
where `eval_call_columns`/`evaluate_field` dispatch. One check per kernel:
it must not raise an error from a null row's stand-in payload (a cast or a
decimal overflow on the zero under a null); kernels already skip nulls for
this, and the injection tests confirm it.

**5. Row movers** (remap through `gather`/`slice`/`append`, no logic of
their own once `Nullness` is in place): filter and selections
(`kernel_filter.cpp`, `filter.cpp`, `bound_filter.hpp`,
`static_range_filter.cpp`), gather (`kernel_gather.hpp`), sort and TopK
(`sort.cpp`, `ordered_chunked.cpp`), joins (`join.cpp`, `join_chunked.cpp`,
`semi_anti_join.cpp`, asof/nearest), head/tail, `distinct`
(`distinct_chunked.cpp`), reshape (`reshape.cpp`: melt carries values;
dcast/transpose values carry, pivot keys are keys), chunk materialisation
and conversion (`operator.hpp`, `chunk_conversion.cpp`,
`materialized_node.cpp`, `pipeline.cpp`), morsels (`morsel.hpp`), lazy
tables and sources (`lazy_table.cpp`), `map_chunked.cpp`, Int32 compaction
(`table_narrow.cpp`), categorical dictionary translation (`operator.hpp`
`translate`: a poisoned row is a null code). Left-join padding is null,
never poison.

### Filters: row poison instead of a decision

A filter whose predicate is poisoned for a row cannot decide whether the row
exists. It does not fail; it keeps the row and adds it to the chunk's **row
poison** set. Row poison then behaves like a poisoned row-existence bit:

- a later filter that is definitely `false` for the row drops it, and its
  poison with it; an inner or semi join that finds no match drops it too;
- every column value of a row-poisoned row counts as poisoned when
  collected;
- aggregates: a group containing a row-poisoned row has poisoned results,
  `count()` included; a group made only of such rows is itself row-poisoned;
- join output rows inherit row poison from either side;
- `head n`/`tail n` and windows are positional: a row-poisoned row among the
  rows they read poisons the positions after it (their content depends on
  whether it exists);
- `order` is unaffected (removing a row does not reorder the others).

This is what lets the optimizer push a filter holding a `panic` below a join
again: the rows the join would have dropped carry row poison into the join
and are dropped there.

### Collection: where poison fires

The query fails with the panic's message when a poisoned value or a
row-poisoned row reaches:

- **the result**: the table or scalar a statement returns (REPL display,
  `ibex_eval`, the generated program's return, `structured_runner`);
- **a sink**: `csv::write` and every other table-sink extern;
- **an extern call**: scalar extern arguments, column-function arguments,
  table arguments, `map { }` rows;
- **an export**: Arrow C data export (Python bridge, Polars engine), ADBC
  parameter binding;
- **a value that must be present**: `scalar(t, c)`, a row count (`head n`,
  `rep`), a rolling window size, a `let` scalar binding;
- **a key** whose value decides structure rather than content: join keys,
  `by` keys, `order` keys, `distinct` keys, dcast pivot keys, `rank` keys.
  (Representable in principle, as row poison is for filters; out of scope for
  v1, and rare: a key computed by an expression holding `panic`.)

A `let t = ..` table binding is not collection: the bound table keeps its
poison, and a later statement that reads it fires or not by the same rules.

The error is `panic: <message>` plus context from the site table and the
collection point: the operator and column of the `panic`, where it was
collected (result, sink, key, ...), and the row index or group key. When
several poisoned values are collected, the one reported is the first in
result order (deterministic; serial and parallel agree, per CONTRACTS §7).

### What happens to phase 1's optimizer barriers

All four are removed, and `contains_panic` stops being an optimizer
concept:

| Phase 1 barrier | Why it is no longer needed |
|---|---|
| filter not moved below an `update` holding a panic (R12) | rows the filter drops carry their poison away |
| filter holding a panic not merged into the filter below (R19) | `false && P` is `false` |
| filter holding a panic not fused with `head`/`tail` (R7/R8) | the fused operator keeps row-poisoned rows in its count; positional rule above |
| conjunct holding a panic not pushed below a join | row poison is dropped by the join with the row |

Dead-column elimination becomes valid too: a column nothing reads is never
collected. The only rewrites that still need care move **key** uses to more
rows (join reordering, key restriction pushdown) when the key may be
poisoned. That needs a small IR analysis, `Poisonability` (`Never`/`Maybe`,
alongside `Nullability`): `Maybe` for an expression holding `panic` and for
anything computed from a `Maybe` column, and for columns of bound tables the
runtime reports as poisoned. It is `Never` for nearly every column, so the
rewrites keep firing.

### Test strategy

The failure to guard against is a kernel that treats poison as null: the
query then succeeds with a null (or a value computed from a null) where it
should have failed. Four layers:

1. **Substitution property (catches dropped poison).** If a query succeeds
   with some cells poisoned, then no poisoned value was collected, so the
   result must not depend on those cells. Run it again with the poisoned
   cells replaced by a null, by two different random values of the type,
   and by the column's own values: every run must give the identical
   result. A kernel that dropped poison usually lets the substituted values
   change the output, and the test names the query and the cell.
2. **Poison-injection mode** (`IBEX_POISON_INJECT=<seed>` in the runtime,
   honoured by `ibex_eval`, `structured_runner` and the generated program):
   every source (scan, `Table { }`, lazy CSV/Parquet chunk) poisons a seeded
   random sample of cells and, separately, whole columns. Applied to the
   parity cases, the e2e corpus, `examples/` and the PDS-H/h2o queries, it
   gives thousands of poison placements for free. For each run:
   - success ⇒ the substitution property above must hold;
   - failure ⇒ the error must be a `panic` from an injected site, and the
     interpreter and the transpiled program must agree (both fail, same
     site) — the existing parity harness with a `.fails`-style comparison.
   A whole poisoned column must fire exactly when the query's result
   depends on that column, which the substitution runs decide.
3. **Invariant checks in debug builds**: at every operator boundary, poisoned
   rows ⊆ null rows, rows in range and ascending, and the number of poisoned
   rows only shrinks through operators that drop rows (filters, joins,
   projections, aggregates collapse it per group) — a gather that lost
   entries trips it.
4. **Unit tests per table row above**: one test per rule (each
   null-absorbing function, each aggregate, each window function, each
   collection point), plus the phase 1 cases inverted where the semantics
   changed (`panic_filter_after_update` now succeeds).

A static complement: the `Nullness` lint (no raw validity outside
`poison.hpp`), and a registry check that every built-in names its poison
rule (P1 to P5), as it already names its null behaviour; an unnamed one is a
startup invariant violation, like an unclassified built-in today.

## Migration

Every existing query that uses a class-A function on a Maybe-null column, or
ungrouped, would stop compiling. Staged:

1. **Add** `default =` (all three forms) and `panic`, with the proofs, and no
   requirement. Fix the three silent zeros: `lag`/`lead` in `update`,
   `rolling_std`, and integer `%`/`floordiv`/`floormod` by zero return null
   without a default (a behaviour change, made once, and justified by "zero
   is a wrong value").
2. **Warn** on every call that would need a default, with the fix-it text
   above. Update the examples, docs, `tests/` and benchmarks to compile without
   warnings. This step measures the real cost: how many calls in `examples/`
   and the PDS-H/h2o queries need a default, and which proof rules would
   remove the most of them.
3. **Require** it (error). Ibex has no `strict` mode yet; if one is added
   first, the requirement goes behind it before becoming the default.

## Phases

1. **Done (2026-12-10), eager semantics; superseded by 1b.** `panic` as an expression: reserved keyword, parser,
   type checker (case arms, coalesce's last argument), runtime (fires only for
   rows that reach it, including the scalar and REPL `case` paths), codegen
   (no change needed: it re-enters the runtime), parity cases that must fail
   (`tests/parity/cases/<name>.fails`), and the optimizer barriers: no filter
   merge, filter-past-update, filter/head fusion or join pushdown that would
   change which rows reach a panic. Not done: the error message carries only
   `panic: <message>`; adding the column, operator and group key is left for
   later, as is evaluating `&&`/`||` lazily (both sides run on every row; SPEC
   §2.7 says so).
1b. **Poison values** (this plan's "Poison values" section), in order:
   1. **Done (2026-12-11).** `Nullness` (`interpreter.hpp`) replaces
      `std::optional<ValidityBitmap>` in `ColumnEntry`, `ComputedColumn` and
      `ColResult::owned_validity`. It derives from that optional and converts
      both ways, so no call site changed and the layout is identical
      (`static_assert`). Deferred to 1b.2, where they start to matter: making
      the conversion from a raw optional explicit, which makes the compiler
      list every site that builds null-ness from scratch (each needs a P1-P5
      rule); `ColResult`'s borrowed `const ValidityBitmap*`; and the lint.
   2. **Done (2026-12-11).** `poison.hpp`: `PoisonSet`, the process-wide
      panic site table, and the row-space helpers (`slice`, `gather`,
      `append`, `merge` with the leftmost site winning, `keep_if`), with
      unit tests. `Nullness` carries a `PoisonPtr`, and its conversion from a
      raw optional is explicit: each of the ~90 places that build null-ness
      says either `Nullness::fresh` (a kernel computed it) or
      `Nullness::rebuilt_from(source, ..)` / `expect_unpoisoned()` (an
      operator moved rows and does not carry poison yet, so it throws rather
      than drop it). Morsel slicing and chunk materialization already carry
      poison. `case` panic arms and `coalesce(.., panic)` now yield poison
      (null plus site) instead of failing; `evaluate_field` is the
      collection point for now and reports the first poisoned row's panic,
      after an always-on check that the poison set is well formed and its
      rows are null and in range. `evaluate_field_carrying` returns the
      poison uncollected for the evaluators that apply a rule (the nested
      `coalesce`). Behaviour is unchanged except that the panic reported is
      the first poisoned row's rather than the first arm's. SPEC §2.7
      states the poison rule, with the conservative current behaviour.
      Moved to 1b.3, where they first have something to test: the
      injection/substitution harness (poison injected at sources would only
      hit the `rebuilt_from` guards today), `ColResult`'s borrowed
      `const ValidityBitmap*`, and the lint.
   3. Propagation, grown consumer by consumer. **Approach (2026-12-11):** an
      IR pass, `mark_poison_carrying` (`poison_carrying.hpp`), runs last on
      each result plan (script, `lower`, and the REPL's statements) and sets
      `FieldSpec::carry_poison` on the `update` fields that hold a `panic`
      and whose column reaches only operators that carry poison. A marked
      field is evaluated with `evaluate_field_carrying` and keeps its poison
      in the table; an unmarked one is collected where it is computed, as
      in 1b.2. So poison is never dropped by an operator that has not been
      taught yet: it never reaches one. Each operator taught to carry
      poison joins the pass's set. Codegen forwards the mark
      (`make_field(.., true)`), each `ibex::ops` step runs with
      `ExecutionContext::collect_poison = false`, and the generated program
      collects its result (`ibex::ops::checked_result`).
      - **Done:** the result (`interpret` collects the first poisoned row,
        lowest row then leftmost column; `interpret_chunks` per chunk),
        `select`, `rename`, a `filter` whose predicate does not read the
        column (serial, morsel-parallel and chunked gathers; a parallel
        gather turns serial when a source is poisoned), and an ungrouped,
        untupled `update` that does not read it. `panic_filter_after_update`
        now succeeds in both paths; `panic_filter_keeps_poison` fails.
        `test_poison_flow.cpp` covers each consumer at 10 and 3M rows.
      - **Done:** fields that read a poisoned column through column
        references, literals, arithmetic, comparisons and `&&`/`||`/`!`
        (`ir::is_poison_transparent`). They take the inputs' poison where
        their result is null (P1 and P2 in one post-pass,
        `evaluate_field_carrying`), and the pass then lets that field's
        own consumers carry it. A transparent field keeps its mark only when
        it reads a column that may be poisoned (bottom-up `settle`), so
        ordinary fields keep their parallel route. Safety nets, each a
        collection point rather than a silent drop: an expression that is
        not transparent collects the poison of the columns it reads
        (`input_poison`); `evaluate_field_maybe_parallel` sends a field that
        reads poison to the field evaluator instead of its direct kernels;
        `update_row_local_chunk` takes the `update_table` bridge for a chunk
        that holds poison or a field that carries it. The last one closed a
        real silent drop found by `r * 2` over a chunk. Guarded updates no
        longer pass poison through (their kept rows read the old values).
      - **Done:** scalar built-ins whose null behaviour is `Propagates` or
        `Introduces` are transparent (P1). A null-inspecting call at the top
        of a field over transparent arguments (`x is null`, `coalesce`,
        `case`, `fill_null` with a literal value) is `Inspecting`
        (`ir::field_poison_rule`): `apply_inspecting_poison` evaluates its
        arguments again with their poison, only when one reads poison, walks
        the poisoned rows, and overwrites those the rule finds poisoned
        (P3, P4). Nested under another expression such a call would hide
        poison from the outer rule, so there it collects. An unmarked field
        that reads poison applies the same rules and then collects, so
        `coalesce(x, p)` with a valued `x` does not fail. `gather_rows`
        carries poison (it serves `case`'s per-arm row subsets).
      - **Done:** aggregates (P5). The pass lets an aggregate read a
        poisoned column when every aggregation reading it has a result its
        consumers carry; keys are never allowed. `AggregateNode::carry_poison`
        marks such a node, and the runtime builds it apart from the physical
        planner (`build_poison_aggregate`: materialize the input,
        `aggregate_table`, then `poison_aggregate_groups`, which finds each
        poisoned row's group by its key among the output rows and poisons
        that group's result of each aggregation reading the row). Operators
        above it skip the planner too (`feeds_poison_aggregate`). A poisoned
        key is collected. `count(x)` lowers to `Int64(x is not null)`, so
        `Inspecting` now looks through one-argument null-propagating calls
        (`peel_poison_wrappers`). Compiled programs set the mark from the
        step's input in `ibex::ops::aggregate`. Known gap: the marks model
        the poison `panic` makes, not a source's, and an unmarked aggregate
        has no safety net; sources are never poisoned today, and the
        injection harness will need one.
      - **Done:** order-dependent calls at the top of an ungrouped update
        field over a transparent argument with literal options
        (`FieldPoisonRule::Ordered`, `apply_ordered_poison`): `lag`/`lead`
        move the poison with the row, `cumsum`/`cumprod` poison every row
        from the first poisoned one on, `fill_forward`/`fill_backward` the
        poisoned row and the nulls they would fill from it. Rolling and
        time-window functions, grouped and `window` updates still collect.
      - **Done:** `order` by named keys moves each row's poison with it
        (the parallel gather in `sort.cpp`; chunk concatenation in
        `append_validity`, which had silently dropped a later chunk's
        poison); its keys are collected, and a bare `order` (every column a
        key) stops the marks. `head`, `tail` and top-k still stop them.
      - **Done:** joins. An output row takes the poison of the input rows it
        is built from, in the columns it takes from them; keys and the
        columns a predicate reads are collected. One wrapper in
        `join_table_impl` (`join_carrying_poison`, poison_join.cpp) serves
        every kind and kernel: it sets the poison aside, adds a row-id
        column to each poisoned side, runs the join and gathers the poison
        through the ids. A marked join skips the streaming join and runs
        whole-table (`build_poison_join`). Under a suffix clause a column is
        carried only when both its plain and suffixed names are allowed. A
        semi or anti join drops its right side's unread poison. Also fixed:
        `Table::add_column_shared` sliced a `Nullness` to its bitmap and
        silently dropped poison (now an overload), and an update field that
        overwrites the column it reads no longer counts as reading a sibling.
      - **Done:** `let` bindings and function table arguments (REPL and
        statement path). A plan `let` was already inlined at each read; one
        that may panic is now bound as a plan even when it is expensive and
        read twice (`ir::plan_contains_panic`), trading a re-run for not
        collecting at bind. A `let` evaluated now (typed, reading a bare
        scalar, a function's local or argument) keeps its poison
        (`KeepPoisonOf`: only that expression's own plan skips collection)
        and, when it holds any, is bound as a plan scanning the table under a
        hidden alias (`bind_table_let`), so every read is either a plan or an
        evaluation of one, which collects. Scans now carry poison from a
        source: `mark_poison_carrying` records on each `ScanNode` which
        columns it may pass on (`poison_allowance`; an unmarked scan passes
        none) and takes the bound tables' poisoned columns
        (`SourcePoison`) so the fields reading them keep their marks;
        `interpret` collects, before running, any other poisoned column a
        scan reads (`collect_scanned_poison`; off for compiled programs,
        which mark the whole program). The whole-script planner (scripts
        with lazy file sources) marks each plan it runs after its own
        passes, and its shared bindings hold their poison like a `let`.
      - **Done:** grouped updates (`update { .. }, by g`). Marked when a
        field carries or its input may hold poison (`UpdateNode::carry_poison`),
        it runs whole-table, field by field (`grouped_update_carrying_poison`,
        poison_update.cpp): a row-local field as an ungrouped update; a
        group-reading one over the input with its poison set aside, then
        rule P5 per group. The grouped kernels expose their source row
        assignments to the poison pass through `GroupMembership`.
        `FieldPoisonRule::Spread` (aggregate calls over
        transparent arguments inside a transparent expression: `sum(r)`,
        `x - mean(x)`) poisons every row of a group whose aggregates read a
        poisoned row; `Ordered` applies the ungrouped rule within each group.
        Keys are collected. A `panic` inside a group-reading field is
        collected where it is computed. Compiled programs set the flag from
        the step's input (`ibex::ops::update`), as for aggregates.
      - **Done:** rolling and time windows. `FieldPoisonRule::Spread` also
        covers rolling calls. A rolling call poisons each row whose window
        holds a poisoned row (`spread_rows`, poison_update.cpp): a count
        window (`rolling_sum(r, 3)`) the row and the ones before it; a
        duration (`rolling_mean(r, 5s)`, or a `window 5s` clause) the rows
        in `(t - 5s, t]`. The kernel and poison pass use `RollingBounds`.
        Both stop at the current row even for equal timestamps. Alignment
        applies to explicit durations too. A marked `WindowNode` (the flag set by
        settle, or by `ibex::ops::window_update` / `windowed_update` from
        the step's input) runs `window_update_carrying_poison`: the input's
        poison set aside, a row-id column added, the windowed update run,
        then each field's rule applied (Ordered per group). Keys are
        collected; the time index cannot be updated, so holds no poison.
      - **Done:** resample, as an aggregate keyed by each row's bucket
        start (`poison_resample_buckets`, window.cpp, unconditional: poison
        reaches a resample only when the marks let it). `head`, `tail`,
        `filter` + `head`/`tail` and `rbind` keep each kept row's poison
        (their kernels gather or slice it); group keys, sort keys and a
        fused filter's predicate are collected. Top-k's bounded heap copies
        cells one by one, so a marked `TopKNode` (settle, or
        `ibex::ops::top_k` from its input) runs it over the input with the
        poison set aside and a row-id column (`select_rows_carrying_poison`).
        `distinct` compares every column it keeps, so it collects. Fixed on
        the way: the generic resample path bucketed a zoned index on UTC
        days (the fast paths on local ones).
      - **Done:** the runtime safety net for source poison. `interpret` and
        `interpret_chunks`, when their scans pass poison on, mark a private
        copy of the plan using the tables actually scanned
        (`prepare_scanned_poison`), so a plan lowered without knowing its
        sources (`parser::lower` then `interpret` over a poisoned registry,
        as the injection harness will do) flags its aggregates, joins,
        windows and top-k, and its fields carry a source's poison like a
        `panic`'s.
      - **Done:** the injection/substitution harness (layers 1 and 2 of
        "Testing"). `IBEX_POISON_INJECT=<seed>[,cells|columns][,poison|null|value]`
        (`poison_inject.hpp`) poisons a seeded fifth of each `Table { }`
        literal's cells, or half its columns whole, in the interpreter, the
        REPL and compiled programs alike (the cells depend only on the seed,
        the column name and the row). A literal is a source like a scan:
        `ConstructNode::poison_allowance` collects what no consumer carries,
        and the runtime marks a plan knowing that literals may be poisoned
        (`ir::kLiteralSources`) while the hook is on; `ibex_compile
        --poison-literals` marks the same way. `PARITY_INJECT_SEEDS=N`
        (`run_parity.sh`, three seeds in CI) runs each parity case under
        each injection: the interpreter and the transpiled program must
        fail on the same injected panic or give the same table, and a table
        must not change when the injected cells are left as they were,
        nulled, or given other values (Int64, Float64, Bool). Found on the
        way: an aggregate's mark collected every column no aggregation
        reads, which it drops (now allowed). Not done: the e2e corpus,
        `examples/` and the PDS-H/h2o queries (their sources are files; the
        hook covers literals only).
      - **Done:** layer 3, as an always-on check where an operator's output
        is materialized (`check_poison_invariants`, cheap: it touches only
        poisoned rows): each poisoned column's rows ascending, unique, in
        range and null. Not done: "the number of poisoned rows only
        shrinks", which needs each operator's row mapping.
      - **Closed without change:** `ColResult`'s borrowed
        `const ValidityBitmap*` and the `std::optional<ValidityBitmap>`
        lint. Poison does not ride through expression kernels: they compute
        over nulls, and the field's rule is applied after them from its
        inputs' poison (`evaluate_field_carrying`), so a kernel cannot lose
        it. And `Nullness` converts from a raw optional only explicitly
        (`fresh`, `rebuilt_from`), which the 142 kernel-local optionals do
        not reach. What neither catches, an operator that moves rows and
        calls the result `fresh` (top-k's heap did), is what the harness
        and the per-operator tests are for. Likewise the registry check
        that every built-in names its poison rule: the rules derive from
        the null behaviour the registry already requires of every scalar
        built-in (`field_poison_rule`), and a call without one collects.
   4. **Done (2026-12-11).** Row poison for filters; Kleene `&&`/`||`.
      A filter whose predicate may be poisoned (it holds a `panic`, or reads
      a column that may be) and whose rows' fate a consumer can carry is
      marked (`FilterNode::carry_row_poison`); it keeps a row whose
      predicate is poisoned and records the row's site in a hidden Bool
      column, `ir::kRowPoisonColumn` (null plus poison at the poisoned rows),
      which it always adds so the schema does not depend on the data
      (`poison_filter.cpp`). That column is ordinary poison to every other
      operator: `select`/`project` (the mark appends it to the projection
      list), `rename`, `order` and a row-local ungrouped `update` carry it, a
      later carrying `filter` merges into it (the earlier site wins) or drops
      the row, and every other operator forbids it, so the filter does not
      carry there and its predicate's poison is collected as before. The
      result (`interpret`, `interpret_chunks`, the compiled program's
      `checked_result`) collects and strips it; a compiled program's
      `ibex::ops` steps keep it between steps (`keep_row_poison`). Kleene
      logic and the rules P3/P4 now apply at any depth: a field made of
      arithmetic, comparisons, `&&`/`||`/`!`, null-propagating calls, `is
      null`, `coalesce`, `case` and `fill_null`, with `panic` as any `case`
      arm or the last `coalesce` argument, is `FieldPoisonRule::Nested`, and
      its poison is computed bottom-up (`nested_poison`, expr.cpp) over its
      value computed with each `panic` read as a NULL. So `y != 0 && case
      { y == 0 => panic(..), else => x / y > 1 }` decides every row, as a
      filter or a field. Found on the way: a poisoned operand under a
      `coalesce` nested in arithmetic was read as a plain null and filled.
      Joins carry it since 1b.5. Not done: aggregates, windows and plain
      `head`/`tail` carrying it (they collect it; the fused filter-head of
      1b.5 applies the positional rule by collecting).
   5. **Done (2026-12-11).** Phase 1's barriers are gone, each replaced by
      the reason it is safe:
      - R12 (a filter past an `update` holding a `panic`): unconditional.
        The rows the filter drops never reach the `panic`; as written they
        would be poisoned and dropped with their poison.
      - R19 (filter merge) and R7/R8 (filter fused with `head`/`tail`):
        allowed when the merged or fused predicate's `panic`s are ones its
        rule passes on (`ir::predicate_evaluates_poison`: Nested or
        Inspecting); a `panic` that would be collected eagerly still keeps
        them apart. Such a filter now always runs whole-table with its
        poison (`filter_evaluates_poison`), carrying or not: a filter that
        does not carry row poison collects only the rows it cannot decide.
        And a filter decides a row by "could it be true": a conjunct of a
        top-level `&&` that is null or false without poison drops the row
        (`evaluate_predicate_carrying`), as the unmerged filters would have
        (`null && p` is poisoned as a value, but dropped either way). The
        fused filter-head (`filter_limit_evaluating_poison`, and
        `ops::filter_head`/`filter_tail` in compiled programs) collects a
        poisoned row only before the last row taken: one after it cannot
        change the result.
      - Join pushdown of a conjunct holding a `panic`: allowed under the
        same rule, to a single side (not a suffixed join). Joins now carry
        row poison from a side whose rows decide nothing else: an inner or
        cross join's either side (`join_carrying_poison` folds the two
        hidden columns into one, the left site first), and the preserved
        side of a left, right, semi, anti or asof join; not under a match
        selection, an assertion or a suffix clause. When the join's
        consumers do not carry it, it is collected at the join's output
        (`JoinNode::collect_row_poison`, `ops::collect_row_poison`), so only
        the rows the join keeps can fail.
      - `Poisonability` (`ir::may_hold_poison`): join reordering
        (`choose_inner_join_order`), the one rewrite that reads a key on rows
        the plan as written would already have dropped, declines when a
        relation holds a `panic`, scans a binding that holds poison, or
        reads a literal under the injection hook (`SourceStats::poisoned`,
        `literals_poisoned`, filled by the REPL). Semi-join reduction and
        probed-key restriction read only keys the join reads anyway.
      `contains_panic` remains only where it is not about rows: a `let`
      bound as a plan rather than a table (repl.cpp). `panic_filter_after_update`
      already succeeded (1b.3); `panic_optimizer_rewrites` and
      `panic_join_pushdown(_keeps)` cover the rest, and test_panic's
      optimizer test now checks results, not barriers. Found on the way:
      compiled `scalar(<subquery>)` saw the hidden column's rows
      (`scalar_of_table` now collects first).
2. **Done (2026-12-11).** `default =` on the aggregates. The null-skipping
   aggregates are null exactly when they have no answer, so no kernel
   changes: the parser reads `f(.., default = d)` as `coalesce(f(..), d)`
   (and `default = null` as `f(..)`), which every route already lowers and
   runs (grouped and ungrouped `select`, grouped `update`, `resample`, whose
   select now accepts scalar calls over aggregates), and the compiled
   program alike. Nullability::Never for a value default and the per-group
   poison of `default = panic(..)` follow from `coalesce`'s existing rules.
   `coalesce` now widens an integer literal to a Float64 or Decimal first
   argument (`sum(d, default = 0)`), and its type error names the types and
   the default. `default =` is refused, not ignored, on every other
   built-in (it was silently ignored before): `count`/`count_distinct`
   (total), `first_null`/`last_null` (a null first element is an answer, so
   their default would need an empty-input test: not yet), `corr_or_nan`,
   and the step-3 functions. Tests: test_default.cpp, parity
   `aggregate_default`, `panic_default(_keeps)`. Open: `corr_or_nan`'s
   replacement (asked).
3. **Done (2026-12-11).** `default =` on `lag`/`lead`, the rolling
   functions, `scalar()` and the number casts.
   - `lag`/`lead` keep `default` and apply it in the kernel, to the rows past
     the edge only (each group's under `by`): a value, `null`, or a `panic`
     that poisons just those rows (`apply_shift_default`; the grouped
     carrying update poisons each group's first/last k rows; the Ordered
     rule accepts a plain default). Found on the way: a null source row
     shifted as its stand-in payload (`lag(x, 1)` after a null gave 0) in the
     general kernel and the grouped native one; now it shifts as a null. The
     compiled filter dropped named arguments (`emit_filter_expr`).
   - The rolling functions desugar as the aggregates do. `rolling_std` with
     fewer than two values is now null, as `std` is, not 0.0.
   - Numeric, Decimal and Date casts keep one input expression and a
     named fallback on `__ibex_try_<cast>`. The evaluator applies the
     fallback when a present input fails conversion. A null input stays
     null. A panic marks only failed conversions.
   - `scalar(t[, c], default = d)` in a scalar `let` and at the REPL: `d`
     for a table with no row (`DeferredScalarSource::fallback`,
     `extract_scalar_or`); a literal, `null` or `panic`. A null cell stays
     null; more than one row stays an error. A `filter` subquery always has
     one row per outer row (an ungrouped aggregate), so `scalar()` there
     refuses `default`, pointing at the aggregate's. Found on the way: a
     correlated subquery's missing keys were null even when the aggregate
     had a default (only a bare count was patched to 0); the left join's
     missing groups now take the selected column's value over no rows.
     Since 2026-12-12 that value is computed from the whole selected
     expression (`max(w, default = 0) + 1` is 1, `count() + 1` is 1), each
     aggregate replaced by its value over no rows; an expression whose value
     cannot be decided that way (`&&` over a null) is refused.
   - Tests: test_default.cpp; parity `lag_default`, `panic_lag_default(_keeps)`,
     `cast_default`, `panic_cast_default_keeps`, `scalar_default`,
     `panic_scalar_default_keeps`, `rolling_default`, `decimal_date_default`,
     `subquery_default`, `panic_subquery_default_keeps`. The parity runner now
     accepts a `.fails` case whose scalar `let` fails.
4. **Done (2026-12-12).** Proof rules into SPEC plus the warning (migration
   step 2), and the row lower-bound analysis.
   - SPEC §7.1 "When a default is needed": the proof table, when a group is
     never empty, how a fallback is stated, and the filter rule (a direct
     operand of a top-level conjunct's comparison needs none), with examples.
   - `ir::calls_without_answer` (`src/ir/no_answer.cpp`) walks a plan as
     lowered (before the optimizer's fusions hide the `coalesce` a default
     became): an aggregate's result is covered when the node above reads it
     only inside a `coalesce` that is not its last argument; an update's,
     filter's and window's calls likewise. Nullability is `infer_schema`'s,
     plus the filters below an unknown-schema source
     (`filtered_present`). `ir::min_row_count` is the row lower bound: a
     literal table, an ungrouped aggregate, `Table(n)`, `rbind`, through
     row-keeping operators and a left/asof join's left side; a filter or a
     scan gives 0.
   - `default = null` is now `coalesce(f(..))` (coalesce takes one argument,
     as SPEC's `T{1+}` already said), so the stated null is visible to the
     check; `lag`/`lead` keep their named argument.
   - Reported as warnings by the REPL (so ibex_eval and the R session) and by
     ibex_compile (`ScriptPlan::warnings` from `lower_script`). The Python
     bridge lowers with `lower()`/`lower_expr` and does not report them.
   - Measured on examples/, benchmarking/, demo/ and python/ (99 scripts,
     lowered without their data, statement by statement): 89 distinct
     warnings in 36 scripts. By kind: `sum` of a maybe-null column 24,
     `mean` 14, ungrouped `sum` over a maybe-empty input 11, `first` 9,
     `min`/`max` 11 (+7 ungrouped), `last` 3, `median` 2, rolling 3,
     `lag`/`lead` 3. 19 scripts have statements that do not lower without
     their data, so this is a lower bound. Every source column is Maybe-null
     (a CSV can grow an empty field), which is what most of these are.
   - Migrated (2026-12-12): every `.ibex` script under examples/,
     benchmarking/, demo/ and python/ compiles without a warning
     (`ibex_compile`, which lowers whole scripts, so also the 19 the
     statement-by-statement count missed). Each call states
     `default = null`, the result it already gave, so outputs are unchanged
     (checked on the scripts that run without external data). The README,
     docs pages (functions, getting started, cheatsheet, comparison, the
     quant demo, the notebook tour) and the playground and REPL demo
     examples likewise, with a sentence on `default =` where aggregates are
     introduced. Left as they are: the benchmark pages and harnesses
     (window_ohlc, ibex_bench, bench_ibex_compiled.sh), which show and run
     the timed queries; and the Polars engine page's generated Ibex.
   - Not yet: the Python and R frontends should emit `default = null`
     where their SQL/dplyr semantics are the contract.
4b. **Done (2026-12-12).** `sum` is total: `0` (of its result type, so
   `0.0` and a Decimal 0 too) for an empty or all-null group, in every route,
   and `rolling_sum` for a window with no value. Chosen over keeping SQL's
   null; 35 of the 89 measured warnings were sums. Measured again the same
   way: 53 warnings in 20 scripts (was 89 in 36).
   - Where: `zero_fill_sums` on `aggregate_table`'s result (the materializing
     kernels, grouped update's broadcast, resample, scalar sums) and on the
     streaming/fused aggregate operators (`ZeroFillSumsOperator`), the
     global-of-empty row, the native grouped update reduction, and the
     rolling kernel. A poisoned group stays poisoned: 0 is for no values,
     not for a value that failed.
   - `agg_nullability`: a sum is Never null; the no-answer check no longer
     warns on `sum`/`rolling_sum`; `default =` on them is refused, as on
     `count` ("always has an answer (0 over no values)").
   - The Python bridge's `nullable_sum` (Polars' null-when-empty sum) is
     `__ibex_null_if_none(sum(x), count(x))`, a new internal builtin; its
     plain `sum` no longer needs `coalesce(.., 0)`. The R backend already
     required `na.rm = TRUE`, whose R result over no values is 0, which
     Ibex now matches.
4c. **Done (2026-12-12).** More proofs, so `default =` is stated less where
   the data is built in the script (`composite-hash/dense-pair.ibex` had
   `median(v, default = null)` over `rand_normal`).
   - `expr_nullability`: a `Generator` call (`rand_*`, `seq`, `rep`) is never
     null when its arguments are; it fell to Maybe, so a generated column
     never proved anything.
   - `std`, `skew`, `kurtosis`, `cov` are proved ungrouped when every column
     is never null and `min_row_count` reaches 2/3/4/2 (a constant column
     still answers 0). `corr` is not (a constant side has none); per group is
     not (no size bound).
   - Checked but left: scripts reading CSV/UDP/Kafka (source columns stay
     Maybe-null by design), and `lag`/`lead` (unprovable).
   - `lower_script` now also checks the table expressions that are not the
     script's last statement (`ScriptPlan::discarded`, dropped by a compiled
     program but still the user's code); it used to check only shared
     bindings, sinks and the result, so a call in an earlier statement never
     warned in `ibex_compile` (the REPL always did). A resource `fn` body is
     checked the same way (its shared bindings in order, then its earlier
     statements and its value), where nothing was checked before. A script that fails
     lowering never reaches the check, so a sweep must only trust scripts
     that compile or fail in codegen.
   - Tests: `test_no_answer.cpp` "a generator's column is never null" and
     "an ungrouped statistic over enough present rows has its values".
4d. **Done (2026-12-12).** Nullable column types: `T?` in a schema field
   (typed `let`, `as`, fn parameter/return, reader return schema). Unmarked
   asserts the column holds no null and is CHECKED: an error naming the
   column and first null row, like a wrong-type column. The assertion is a
   `Nullability::Never` proof for everything downstream, so aggregates over a
   declared column need no `default =` (decided with the user: unmarked is
   non-null, a breaking default; a violation is an error, not poison).
   - Where: lexer `?` (`TokenKind::Question`), `parser::SchemaField::nullable`,
     `to_ir_schema_fields` (`nulls`), `infer_schema` Ascribe (asserted fields
     are `Never`), `check_ascriptions` (settled statically only where the
     input already proves it), the runtime check in `materialized_node.cpp`,
     and the emitter (`ibex::ir::Nullability::Never` in the emitted field).
   - A reader's declared return schema stays `Maybe` in `build_source_schemas`
     (names and types are trusted, nullability is not), so the ascription it
     is wrapped in runs the check.
   - The REPL's lazy sources now carry `lazy_schema_info` (footer
     `null_count == 0` => `Never`) into `build_lower_context`, so an
     unmarked ascription over a Parquet source is settled from the footer and
     the source stays lazy (PDS-H sources: no decode).
   - Migrated: tests that ascribe nullable data (`test_join.cpp` null keys,
     the lazy-source laziness tests) write `?`; `q01`, `q02`, `q17` shed three
     `default = null`s (outputs identical to the release binary).
   - Not yet: a source with no null statistics (a CSV, a Parquet written
     without stats) decodes each unmarked ascribed column once to check it;
     the check is O(rows) per column, word-wise would be faster.
5. The list plan picks this up: `list_first(xs)` etc. need `default` unless
   the list facts prove non-emptiness.
6. Migration step 3.

## Decisions (2026-12-10)

- **Row poison for filters** (2026-12-11): a filter whose predicate is
  poisoned for a row keeps the row as a poisoned row instead of failing.

- **Poison values, not eager panics** (supersedes phase 1's rule): a
  `panic` yields a poisoned value; the query fails only when one is
  collected. Chosen because the eager rule, and the "fires only for rows in
  the result" alternative, reject valid programs depending on which
  rewrites run; preferred over lazy thunks.

- **Named only, for now.** `default` is never positional; `first(xs, 0)`
  reads like an index.
- **`default = null` is allowed** in Ibex syntax. The goal is totality, and
  `default = null` is a stated fallback. Separate names such as
  `min_or_null` (or the existing `corr_or_nan`) are strictly worse: they
  split one function into a family.
- **`panic`, not `err`.** Ibex has no error handling, so the call is not
  catchable.
- **Message formatting** is nice to have, not v1.
- **Class B lints** only under a `strict` mode, which does not exist yet.
- **NaN is an answer** and a valid float: `corr_or_nan` and `mean` of an
  all-NaN group need no default.
- **Constant defaults** only in v1.
- **Integer `%`/`floordiv`/`floormod` by zero return null** (migration step
  1).
- **`panic` is reserved** as a keyword, so a column named `panic` cannot
  shadow it.
- **`corr_or_nan` is removed**, not kept as an alias (there are no users to
  migrate). It goes in phase 2, once `corr(x, y, default = ...)` exists. To
  carry over:
  - It is not exactly `corr(x, y, default = NaN)`: it gives NaN where `corr`
    is undefined (a constant side, one pair) but **null** with no complete
    pair, which is what Polars does. The Polars engine (`python/ibex/_lower.py`,
    PDS-H q9) needs that split. Either the lowering emits a `case` on the
    pair count around `corr(..., default = NaN)`, or the "no answer" cases of
    `corr` are split so the default applies only to "undefined" and no pairs
    stays null. To decide in phase 2.
  - It keeps q9 as one fused paired aggregate (`python/performance.md`); the
    replacement must lower to the same kernel.
  - Touches: SPEC (~812, ~835, ~2989), `examples/correlation.ibex`, the REPL
    completion list, `ir::AggFunc::CorrOrNan`, `tests/test_interpreter.cpp`.
- **Partial functions in `filter`:** the top-level-conjunct rule above
  (proposed in answer to the question; to confirm).

## Open questions

- **Poisoned keys.** v1 fires on a poisoned join/group/order/distinct key.
  Representing them (a poisoned key matches nothing but marks its rows) is
  possible; worth it?
- **`first`/`last` precision.** v1 poisons the whole group; the exact rule
  only needs rows up to the one returned.
- **Bound tables across statements.** A `let` binding keeps poison; the
  REPL then displays nothing for it. Should `:schema`/`:head` show which
  columns carry poison?

- **Error collection**: fail on the first error, or collect up to N failing
  groups into the message? First error in v1.

## Not verified

- How many existing queries (examples, docs, tests, benchmark queries) would
  need a default under step 3. Step 2's warning is the measurement.
- Whether every aggregate kernel already distinguishes "no value seen" from
  "result is null" cheaply enough to make the check free; most must, since
  they return null today, but `quantile`/`median` and the window kernels were
  not checked.
