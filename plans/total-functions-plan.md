# Total functions: `default =`, `err(...)` and proofs

**Status: proposal, 2026-12-10. Nothing implemented.** Written while designing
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
explicit `null`, or `err("...")`, an escape hatch for users who know
something the compiler does not, or who would rather the job fail.

## Inventory

Each class needs a different treatment.

### A. Partial functions that answer null (or a zero) today

| Function | Has no answer when | Today |
|---|---|---|
| `min`, `max`, `sql_min`, `sql_max`, `mean`, `median`, `quantile` | no non-null value in the group | null |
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

`sum` (0 over no values), `count`, `count_distinct` and `count()` are total
and stay as they are.

### B. IEEE special values

| Function | Special case | Today |
|---|---|---|
| `x / y` (Float64 result) | `y == 0` | ±inf, NaN |
| `log(x)` | `x <= 0` | -inf, NaN |
| `sqrt(x)` | `x < 0` | NaN |
| `x % y`, `floordiv`, `floormod` (Int64) | `y == 0` | **0** (SPEC ~553, the "safe-arithmetic rule") |

The float cases are total in IEEE arithmetic and stay so: making `/` require a
proof would make arithmetic unusable. The integer zero-divisor rule is a
silent zero like `lag`'s, but changing it is a separate decision (it matches
no reference engine's error either: Polars gives null). Recorded under open
questions. This plan only gives them an opt-in strict
form through `err` in a `case` (below). Optional lint warnings are an open
question.

### C. Existing runtime errors

These already fail loudly; the plan does not change them, but `err` gives the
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

1. **An expression of the result type**: `min(x, default = 0)`,
   `std(r, default = 0.0)`, `lag(p, 1, default = p)`. Allowed expressions in
   v1 are literals, scalars, and anything already constant in the function's
   context. In a grouped aggregate that includes group keys and other
   aggregates of the same group. In a window or row function it includes
   columns of the current row, so `lag(p, 1, default = p)` means "the change
   is zero on the first row".
2. **`null`**, which keeps today's semantics and says so:
   `min(x, default = null)`. The result is Maybe-null. This is the spelling
   the Polars engine and any SQL-facing frontend generate, since those
   semantics are their contract.
3. **`err("message")`**, which fails the query when this call has no answer
   (below).

A plain built-in currently cannot take named arguments; `rank` and `rep`
already document their own (SPEC §10), so `default` becomes one more
documented exception, accepted on every function in class A. `default` is
not a keyword (only C++ code uses it); it stays an argument name.

Typing: the default must have the function's result type, with the usual
widening (an `Int64` literal for a `Float64` result is fine). `err(...)` has
the bottom type and fits any slot.

### `err("message")`

A built-in expression of the bottom type. When evaluated, it raises a runtime
error and does not return. It is allowed:

- as the value of `default =`;
- as a `case` arm, including `else`:
  `case { y == 0 => err("zero divisor"), else => x / y }`. This also gives a
  strict division without a new operator;
- anywhere a value of any type is expected (`coalesce(x, err("x missing"))`).

Laziness is the point, and the runtime already provides it: untaken `case`
arms are not evaluated per row (`src/runtime/expr.cpp`, "an arm a row does
not take cannot fail it or call an extern for it"). `default = err(...)`
lowers to the same check, so a query fails only if a row or group reaches it.

The error message the user sees adds context to theirs: the function, the
output column and the operator, then the group key values (grouped) or row
index (row-wise). For example: `err: "first element expected" in
list_first(xs) for column 'head', group (sym = "ABC")`. v1 takes a string
literal message only; formatting values into it can come later.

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
  help: add `default = <value>`, `default = null` or `default = err("...")`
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
| constant offset at frame start | none; always unprovable | `lag`/`lead` always need `default` |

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

### Optimizer and parity

`err` makes evaluation order visible, so the optimizer must preserve **which
rows and groups reach an `err`**:

- No filter pushdown or reordering across a projection or aggregate that
  contains `err`, when the move would change which rows reach it. A filter
  that only removes rows can be pushed below; one that adds rows (an outer
  join's padding) cannot. The simplest v1 rule: an expression with `err` is a
  barrier for predicate pushdown in both directions, and it is relaxed later
  case by case.
- No speculative evaluation of `err` arms (vectorized kernels that compute
  both arms and blend must treat an `err` arm as "fail if any selected row
  takes it").
- Short-circuit kernels for `default = <value>` are free: the value is
  computed only for groups with no answer.

`ibex_compile` must give the same error for the same input. The error does
not have to come from the same row when several rows would fail; the query
fails either way. The parity suite gets cases that must fail, with the
expected message matched as a prefix.

### Polars engine and other frontends

Frontends that promise Polars or SQL semantics emit `default = null` (or
`default = NaN` where Polars gives NaN), so their behaviour does not change
and they never hit the requirement. The rule applies to Ibex surface syntax
only.

## Migration

Every existing query that uses a class-A function on a Maybe-null column, or
ungrouped, would stop compiling. Staged:

1. **Add** `default =` (all three forms) and `err`, with the proofs, and no
   requirement. Fix the two silent zeros: `lag`/`lead` in `update` and
   `rolling_std` return null without a default (a behaviour change, made
   once, and justified by "zero is a wrong value").
2. **Warn** on every call that would need a default, with the fix-it text
   above. Update the examples, docs, `tests/` and benchmarks to compile without
   warnings. This step measures the real cost: how many calls in `examples/`
   and the PDS-H/h2o queries need a default, and which proof rules would
   remove the most of them.
3. **Require** it (error). Optionally first behind a `strict` flag or a
   per-file pragma, then by default.

## Phases

1. `err` as an expression: parser (built-in call, bottom type), type
   checker, runtime (`case` arm laziness already in place), codegen, error
   message context, parity cases that must fail.
2. `default =` on the aggregates: typing, the "no answer" check in the
   aggregate kernels (they already track whether a group saw a value, since
   they return null today), Nullability::Never for value defaults.
3. `default =` on `lag`/`lead`, the rolling functions, `scalar()` and the
   string-to-number casts.
4. Proof rules into SPEC plus the warning (migration step 2), and the row
   lower-bound analysis.
5. The list plan picks this up: `list_first(xs)` etc. need `default` unless
   the list facts prove non-emptiness.
6. Migration step 3.

## Open questions

- **Named, not positional.** `first(xs, 0)` reads like an index. The plan
  uses `default =` only; is a positional form ever allowed?
- **Is `default = null` in Ibex syntax a smell?** It is needed for frontends
  and keeps a way to say "SQL semantics, on purpose". Alternative: a separate
  `min_or_null`. Named argument preferred, so the family stays one name.
- **Name `err`** versus `fail`, `error`, `panic`. A column named `err` would
  shadow it under the usual resolution order (column → lexical → built-in);
  is that acceptable, or should `err` be reserved?
- **Message formatting**: `err("no price for {sym}")` with column/key
  interpolation, checked at compile time.
- **Class B lints**: warn on `x / y` when `y` is a column that is not proved
  non-zero? Probably too noisy; maybe only under `strict`.
- **NaN-producing aggregates** (`corr_or_nan`) and `mean` of an all-NaN
  group: NaN is an answer, so no default; confirm.
- **`default` evaluated per group or once?** A constant expression is
  evaluated once; one using group keys per group. Does any form need to see
  the group's rows (e.g. `default = first_null(x)`)? Probably not in v1.
- **Error collection**: fail on the first error, or collect up to N failing
  groups into the message? First error in v1.
- **Integer `%`/`floordiv`/`floormod` by zero** return 0. Keep, make it
  null, or require a proof or `default`? Out of scope for v1, but the same
  argument as `lag`'s zero applies.
- **Lag in `filter`** already gives null (no match). Does it need a default,
  or is "out of range rows never match" accepted as total? Requiring one there
  would break the documented `num == lag(num, 1)` pattern.

## Not verified

- How many existing queries (examples, docs, tests, benchmark queries) would
  need a default under step 3. Step 2's warning is the measurement.
- Whether every aggregate kernel already distinguishes "no value seen" from
  "result is null" cheaply enough to make the check free; most must, since
  they return null today, but `quantile`/`median` and the window kernels were
  not checked.
