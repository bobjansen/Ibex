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
(`sum` is not: SPEC §3 gives null for a group with no valid observations.)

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

Laziness is the point, and the runtime already provides it: untaken `case`
arms are not evaluated per row (`src/runtime/expr.cpp`, "an arm a row does
not take cannot fail it or call an extern for it"). `default = panic(...)`
lowers to the same check, so a query fails only if a row or group reaches it.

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

`panic` makes evaluation order visible, so the optimizer must preserve **which
rows and groups reach an `panic`**:

- No filter pushdown or reordering across a projection or aggregate that
  contains `panic`, when the move would change which rows reach it. A filter
  that only removes rows can be pushed below; one that adds rows (an outer
  join's padding) cannot. The simplest v1 rule: an expression with `panic` is a
  barrier for predicate pushdown in both directions, and it is relaxed later
  case by case.
- No speculative evaluation of `panic` arms (vectorized kernels that compute
  both arms and blend must treat an `panic` arm as "fail if any selected row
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

1. **Done (2026-12-10).** `panic` as an expression: reserved keyword, parser,
   type checker (case arms, coalesce's last argument), runtime (fires only for
   rows that reach it, including the scalar and REPL `case` paths), codegen
   (no change needed: it re-enters the runtime), parity cases that must fail
   (`tests/parity/cases/<name>.fails`), and the optimizer barriers: no filter
   merge, filter-past-update, filter/head fusion or join pushdown that would
   change which rows reach a panic. Not done: the error message carries only
   `panic: <message>`; adding the column, operator and group key is left for
   later, as is evaluating `&&`/`||` lazily (both sides run on every row; SPEC
   §2.7 says so).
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

## Decisions (2026-12-10)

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

- **Error collection**: fail on the first error, or collect up to N failing
  groups into the message? First error in v1.

## Not verified

- How many existing queries (examples, docs, tests, benchmark queries) would
  need a default under step 3. Step 2's warning is the measurement.
- Whether every aggregate kernel already distinguishes "no value seen" from
  "result is null" cheaply enough to make the check free; most must, since
  they return null today, but `quantile`/`median` and the window kernels were
  not checked.
