# Unsupported-feature survey

## Pinned Polars 2.2.0 after native nearest joins

Nearest joins add 270 required matches. The three remaining comparisons
previously blocked on the strategy use floating-point indices. The selected
suite now has 3,289 required matches and 1,271 declines.

## Survey after forward as-of joins

All 252 comparisons previously blocked on forward matching now pass. The last
six exercised trailing null keys across quote batches, with inclusive and strict
matches. The same change enabled six backward comparisons. Together with the
earlier tolerance and ordering changes, the selected suite now has 3,019
required matches and 1,541 declines.

## Survey before forward as-of joins

Of the 1,833 declined comparisons after the initial backward as-of join implementation,
17 now match with Date indices. That leaves 1,816 declines and 2,744 required matches.
The counts cover the first blocker recorded for each lazy collection. Repeated collects
and parametrized tests contribute separately. A query may expose another blocker
once its first one is fixed.

| First blocker | Before Date joins | After Date joins |
|---|---:|---:|
| List storage or list-producing operations | 371 | 371 |
| Float32 | 43 | 41 |
| UInt64 | 207 | 205 |
| Temporal literal precision lost in the visitor | 11 | 11 |
| Int128 or UInt128 | 340 | 340 |
| Other input types or struct construction | 53 | 53 |
| Nearest as-of strategy | 273 | 273 |
| Forward as-of strategy | 252 | 252 |
| Backward as-of key type | 59 | 42 |
| Backward as-of ordering proof | 29 | 29 |
| Backward as-of tolerance range | 11 | 11 |
| Time-bucket index or window options | 32 | 32 |
| Ordering, gather, or slice | 37 | 37 |
| Other grouping, windows, or reductions | 25 | 25 |
| Other casts | 16 | 20 |
| Temporal mean or median | 13 | 13 |
| Other expressions and plan operations | 61 | 61 |
| **Total** | **1,833** | **1,816** |

Four mixed-dtype division comparisons changed which cast they reported first
between runs. All four still decline.

Int128 and UInt128 are out of scope and account for 340 first blockers. List
operations and Float32 account for another 412. Setting aside 205 deferred
UInt64 cases and 11 cases where the visitor discards temporal precision leaves
**848 declined comparisons for prioritization** in the selected suite.

At the time of this survey, forward as-of joins accounted for 252
first blockers and give a concrete financial query: find the first quote at or
after an event. Forward matching also supplies the later candidate needed for
nearest joins (273 first blockers), where equidistant neighbors and duplicate
keys need separate tests. For daily reporting, time-bucket indices and window
options account for another 32, and temporal mean or median for 13.

Reproduce the breakdown on a conformance report with
`python3 python/conformance/declines.py build/date-asof-suite/report.json --details`.
A list-valued input or `implode` result counts toward the List bucket. A list
literal alone can occur in a scalar operation, so it stays in the expression
bucket. The historical run below used a different upstream pin and selection.

## Historical Polars 2.0.0 survey

This survey analyzes the initial pinned Polars 2.0.0 run described in
[README.md](README.md), plus the adapter's explicit capability checks. It does
not change engine support. There were 1,578 rejected lazy collections across
330 tests, 52 matching collections, and zero mismatches. Another 730 tests
never exercised Ibex.

Counts below describe **the first rejection reached per collection**, not
independent feature counts, workload popularity, or the number of tests that
implementing a feature would make pass. Parametrization and repeated collects
amplify counts. A single query can contain several unsupported features.

| First blocker | Rejected collections | Observed gaps |
|---|---:|---|
| Input dtypes | 1,144 | Other integer widths, Float32, temporal types, Decimal, Struct, Null |
| Plan operations | 271 | MapFunction 259; Distinct 5; Join 4; Slice 3 |
| Aggregates | 49 | Column count, first/last, implode, median, min/max, n_unique, first/last non-null; nonnumeric means |
| Expression operations | 49 | Expression SortBy 36; Sort 9; Window 4 |
| Scalar/vector functions and operators | 33 | Struct construction, fused arithmetic, anonymous functions, ranges, floor division, abs/negation, cumulative functions, logarithms, string extraction, and optimizer-generated predicates |
| Literal forms/dtypes | 21 | Unsigned/128-bit literals and Series literals |
| Grouping/update semantics | 10 | Dynamic/rolling/UDF/sliced groups, computed/renamed group keys, reduction broadcasting |
| Casts | 1 | Duration cast |

## Dtypes dominate the visible failures

At the time of this initial survey, the adapter accepted resident Int64,
Float64, Boolean, String, Date, and Categorical columns. In that run, first
dtype rejections were:

| Type | Collections |
|---|---:|
| Int32 | 331 |
| Int8 | 128 |
| UInt8 | 122 |
| Int16 | 108 |
| UInt32 | 107 |
| UInt16 | 106 |
| UInt64 | 74 |
| UInt128 | 54 |
| Int128 | 50 |
| Datetime/Duration/Time, including timezone-aware datetimes | 50 |
| Struct | 5 |
| Float32 | 4 |
| Decimal | 3 |
| Null | 2 |

Int8/Int16/Int32, UInt8/UInt16/UInt32, and Float32 account for 906 first
rejections. These are a useful first target, but widening input buffers alone
is insufficient: Polars' expression promotion, aggregate result types and
overflow behavior must be preserved. UInt64 and 128-bit integers need separate
range/representation decisions. A wholly Null column is also different from
a nullable Int64 column; the latter already works.

For example, the upstream first/last group tests use an Int32 `idx` column.
Many reject that column before reaching the unsupported first/last aggregate.
Supporting Int32 will reveal those next blockers rather than make all of the
affected tests pass.

## Plan nodes bundle different features

`MapFunction` is a visitor node category, not a single user operation. Small
visitor probes confirm that `.set_sorted()` appears as `hint_sorted`, while
unpivot and explode appear under the same category with different payloads.
The large dynamic-group parametrization calls `.set_sorted()` before dynamic
grouping and variance/square-root expressions; its current rejection hides
those additional gaps.

Sortedness hints should therefore be considered separately from data-shaping
operations. Join, distinct and explicit slice nodes are also rejected, but
their small counts reflect the selected test modules: the dedicated join,
unique and slice modules were not part of this initial survey.

## Reductions and expressions

The adapter currently translates numeric sum/mean and row count (`pl.len()`).
The observed aggregate rejections are:

* Visitor `count`: 17; this name covers both non-null column count and
  column length. Its `include_nulls` option distinguishes their semantics.
* `first`: 13; `last`: 1; first/last non-null: 1 each.
* `implode`: 7; `median`: 4.
* `min`, `max`, `n_unique`: 1 each.
* Mean of Boolean or Date inputs: 2.

Two more quantile rejections appear in the function category because that is
how the visitor exposes them. Grouped scalar reductions do not cover list
aggregation, filtered reductions, arbitrary group expressions or broadcasts
such as subtracting a global mean inside `with_columns`.

Frame-level column-key sort is supported. The 49 expression-node rejections
instead concern expression-level sort/sort_by and window expressions such as
`.over(...)`.

Several optimized forms need their own translation: fused arithmetic, dynamic
predicates, and the visitor's `negate` function can reject otherwise familiar
arithmetic. Supporting the source-level operator is not always sufficient.

## Adapter gaps versus native capability

These are limitations of the current Polars integration. The native IR already
defines Min, Max, First, Last, Median, CountDistinct, Stddev and Quantile
aggregates, as well as join variants. Mapping them into the adapter remains
work: null behavior, output types, aggregate options, ordering and quantile
interpolation must agree with Polars. Native capability alone does not establish
compatibility.

Source inspection also identifies explicit limits that this run did not
necessarily reach: floating-point grouping keys; computed sort keys; most
casts; remote/multiple-file scans and nondefault Parquet policies; and
background/batch/async execution, lazy sinks and sinks other than
`sink_parquet` (supported since 808b962f). These have no occurrence count here.

## Coverage gaps and suggested order

The harness currently observes explicit lazy collection during test bodies.
Eager/Series-only tests are unexercised, including all 15 selected vertical
aggregation tests. Dedicated join, window, I/O, string and nested-type modules
were not selected. This report is therefore a starting inventory, not a
complete Polars feature matrix.

Suggested implementation order, based on the evidence rather than predicted
pass counts:

1. Narrow integer and Float32 input/result compatibility, with explicit dtype
   and promotion checks; keep wide integers a separate task.
2. Sortedness-hint handling, distinct from the other MapFunction variants.
3. Common existing-native reductions: column count, min/max, first/last, then
   distinct count and median with their Polars semantics verified.
4. Common expression translations: numeric casts, negation/abs, supported
   fused arithmetic forms, and reduction broadcasting.
5. Expand targeted lazy coverage for joins, windows, temporal operations and
   I/O before prioritizing these larger additions from occurrence counts.

After each change, rerun the survey to reveal next blockers and promote newly
passing query ordinals into the regression baseline. Keep eager-only and
unselected features visible as unmeasured rather than treating them as either
supported or unsupported.

## Int32 follow-up

The adapter now widens Int32 inputs to native Int64 storage and wraps
Int32-valued expression/reduction results modulo `2**32` into the signed range.
It returns the declared Polars output types without introducing native Int32
variants. Checked Int64-to-Int32 narrowing remains outside this support.

The same survey now records 20 passing tests, 326 tests with unsupported
queries and 730 unexercised tests. Query matches increased from 52 to 73;
rejections decreased from 1,578 to 1,557, with zero mismatches. The modest gain
relative to the original 331 Int32 first rejections illustrates the masked
blockers: many queries now get farther but reject another operation. Newly
matching queries are included in `required_pass_queries`.

## Float32 follow-up

Float32 inputs now widen to Float64, with Float64 arithmetic/reductions and
only the declared Float32 outputs narrowed at export. This intentionally
retains intermediate precision rather than reproducing Polars' Float32
rounding. It can affect cancellation, overflow/underflow and predicate results;
see the engine README and its explicit policy tests. No native Float32 variant
or intermediate rounding operations were introduced. Float grouping keys and
explicit Float64-to-Float32 narrowing casts remain unsupported.

The survey now has 23 passing tests, 323 tests with unsupported queries and
730 unexercised tests; 76 matching queries, 1,554 rejections and zero mismatches.
The upstream checks and tolerances remain unchanged. Newly matching queries
are promoted into the required regression baseline.

## Small-integer follow-up

Int8, Int16, UInt8 and UInt16 now also use native Int64 storage. Arithmetic
wraps in the signed or unsigned range of the planner's result dtype. Their
sums promote to Int64, so they do not wrap at the original column width.
Wrapping casts and safe widening casts are supported. UInt32 and UInt64
resident and Parquet inputs remain explicitly unsupported.

The same survey now has 45 passing tests, 301 tests containing unsupported
queries and 730 unexercised tests. There are 132 matching queries and 1,498
rejections, with zero mismatches or support regressions. Newly matching
queries are added to the required baseline.

## Initial temporal support

Resident timestamps and durations now normalize to checked Int64 nanoseconds,
preserving the logical unit and timezone for export. Basic transport, null
checks, comparisons, filters, grouping, sorting, min/max and duration sums are
covered by dedicated tests. No new native column variants were introduced.

The pinned survey still has 132 matches and 1,498 rejections: its temporal
cases expose subsequent blockers such as means, arithmetic, precision-losing
casts and the visitor's timestamp-literal precision loss. Nanosecond timestamp
literals and temporal Parquet scans remain explicit rejections rather than
silently losing precision, overflowing during rescaling or falling back to
another execution engine. The accepted nanosecond range applies to both
timestamps and durations.


## First/last follow-up

Polars default first/last reductions now select the edge row including its null
through native `first_null`/`last_null`. The existing Ibex `first`/`last` still
skip nulls and implement `ignore_nulls=True`. The new native reducers initially
use materialized aggregation. Both empty global results (one null row) and
empty grouped results (no groups) preserve their expected types.

The same pinned survey now has 60 fully passing tests, 286 tests containing
unsupported queries and 730 unexercised tests. Matching queries increased from
132 to 339; rejections decreased from 1,498 to 1,291, with zero mismatches or
support regressions. All 207 additional matches are required in the baseline.
The nondeterministic first-index test compares sums upstream; its specific
manifest rule compares full row multisets without requiring group order.

Null-skipping Date reductions remain unsupported by the native implementation.
Polars can simplify an edge reduction over computed values into an expression
Slice, which remains unsupported by this adapter; the computed-input path is
covered with optimizer simplification disabled. Struct/list outputs remain
outside the agreed scope.


## Column count and length follow-up

Both Python frontends now support `col("x").count()` (non-null values) and
`col("x").len()` (all values including nulls), returning UInt32. Empty global
reductions return zero, and empty grouped reductions produce no groups. NaN
and false Boolean values count as present. Computed row-expression counts use
a native non-null indicator reduction; simple columns use existing native
`count(col)`. No native runtime changes were required.

The visitor calls both forms `count`, with a Boolean `include_nulls` option.
Of the 233 count rejections after the first/last work, 232 were column lengths;
only one was a non-null count. All 233 now get past that translation: 116 reach
reduction broadcasting in `with_columns`, 116 reach the `repeat` function, and
one reaches an expression Filter. The selected survey still has 339 matching
queries, 1,291 rejections, 60 fully passing tests, 286 tests with unsupported
queries and 730 unexercised tests. There are zero mismatches or support
regressions. Dedicated tests verify the newly accepted count semantics.

Current first-blocker totals are below. Broadcasting is classified under
grouping/update semantics, correcting two previously misclassified cast rejections.
Structs and lists remain intentionally outside the project scope.

| First blocker | Rejected collections | Observed gaps |
|---|---:|---|
| Input dtypes | 384 | UInt32/64, 128-bit integers, List, Struct, Decimal, Null, Time |
| Plan operations | 271 | MapFunction 259; Distinct 5; Join 4; Slice 3 |
| Functions/operators | 221 | Repeat 116; EqValidity 58; quantile 11; struct construction, fused/temporal arithmetic and others |
| Literals | 179 | Null 58; unsigned/128-bit 118; Series 3 |
| Grouping/update semantics | 126 | Reduction broadcasting 118; dynamic/rolling/UDF/sliced groups and computed keys 8 |
| Expression operations | 50 | SortBy 36; Sort 9; Window 4; Filter 1 |
| Aggregates | 35 | Median 16; list aggregation 8; Boolean/temporal means 8; numeric min/max and distinct count 3 |
| Casts | 25 | Lossy temporal casts/timezone changes 24; temporal/non-temporal casts 1 |
| **Total** | **1,291** | |
