# Ibex Engine for Polars (experimental)

Use real Polars expressions and lazy frames, then execute the complete supported
pipeline in Ibex and receive a real Polars DataFrame:

```python
import polars as pl
from ibex_polars import IbexEngine

engine = IbexEngine()
query = trades.lazy().group_by("symbol", "day").agg(avg_price=pl.mean("price"))
result = query.collect(engine=engine)
```

To write the result straight to a file, sink it through the engine:

```python
pl.scan_parquet("trades.parquet").filter(pl.col("qty") > 10).sink_parquet(
    "out.parquet", engine=engine)
```

Ibex streams the query result into its native Parquet writer for supported
local paths. The native writer supports Zstandard, Snappy, uncompressed
output, boolean statistics, and explicit row group and data page sizes.
Polars' writer handles other options and destinations, including partitioned
writes, cloud storage, and file objects. Use the eager sink with IbexEngine.

## Install

Prebuilt wheels cover Python 3.11–3.14 on Linux x86_64 (glibc 2.28+) and
Windows x86_64; no compiler is needed. Install the v0.5.0 release:

```bash
pip install ibex-polars --find-links https://github.com/bobjansen/Ibex/releases/expanded_assets/v0.5.0
```

Every tagged [release](https://github.com/bobjansen/Ibex/releases) from v0.5.0
on attaches wheels; replace `v0.5.0` with the tag you want. To track the
current `main`, use the `wheels-latest` prerelease, which CI rebuilds on every
push to `main`:

```bash
pip install --pre ibex-polars --find-links https://github.com/bobjansen/Ibex/releases/expanded_assets/wheels-latest
```

Its wheels carry development versions (such as `0.5.1.dev12`), and pip skips
those unless given `--pre`.

macOS (Apple silicon) wheels are built only on request, by running the
"Python wheels" workflow by hand with the macOS option.

The wheel bundles the native bridge and its Arrow/Parquet libraries and pulls
in `polars==2.2.0`, `pyarrow` and `numpy`. To build one from a checkout
(compiles Arrow, so the first build takes a while):

```bash
pip wheel --no-deps ./python -w dist    # or: uv build --wheel python
```

For development against a source build instead, see the
[build instructions](https://github.com/bobjansen/Ibex/blob/main/python/README.md#building-from-source).

## Semantics

Imports and upstream q01/q06 query bodies remain unchanged; select
the Engine at collection. `pl.Config.set_engine_affinity(engine)` can select
it as the default for lazy collection.

Polars constructs and optimizes the logical plan. A version-pinned adapter
translates that plan to the shared Ibex evaluator. Filters, arithmetic,
aggregation and sorting execute in Ibex. Polars supplies source column handles
and converts the output into its public container/dtypes. Unsupported plans
raise before native binding/execution; there is no automatic fallback.

When visitor 15.2 rejects a join with a fused predicate, preparation revisits
the same query with Polars predicate pushdown disabled. This exposes ordinary
join/filter nodes for Ibex to optimize. Caller flags are copied, all other
visitor errors still propagate, and execution remains entirely in Ibex.

Column `count()` counts non-null values, while `pl.len()` counts all rows.
Both return UInt32 and return zero for empty input. NaN and false Boolean
values count as present. Computed row-expression counts are also supported.

Floating `round(decimals, mode=...)` supports 0–15 decimal places and both
`half_to_even` and `half_away_from_zero`. It preserves nulls, NaNs, infinities
and signed zero without converting large floats to Int64. Rounded reductions
run after aggregation in the same native plan. Float32 follows the existing
Float64-intermediate policy. Supported integer rounding is an identity.
Higher precisions remain explicitly rejected.

Optimizer-generated fused arithmetic (`fma`, `fms`, `fsm`) is translated to
multiply/add/subtract in its original operand order, preserving separate
floating-point rounding and the existing narrow-integer wrapping policy.

Column-expression `.len()` includes nulls and returns UInt32; for supported
row expressions its result equals the frame row count. Polars exposes this
through the same visitor aggregate as `.count()`, with `include_nulls=True`.

`pl.repeat(value, pl.len())` and `pl.repeat(value, row_expression.len())`
fill the current frame with a supported scalar literal, including typed nulls.
These execute through native scalar broadcasting. Optimizer-generated repeats
and their shared length columns are supported. Explicit literal lengths,
non-scalar values, and lengths that might change the frame height remain
unsupported. Untyped Null and other unsupported literal dtypes remain rejected.

A `select` containing only scalar expressions returns one row, even on empty
input. Alongside row expressions, scalars broadcast to the result height.
Alongside global reductions they share the reduction result’s single row.
Resident Polars `Null` columns retain their dtype and height on collection.

First/last reductions preserve the selected edge row's null by default;
`ignore_nulls=True` selects the first/last present value instead. The default
uses native `first_null`/`last_null`; the null-skipping variant uses native
`first`/`last`. Empty global reductions return one null row; empty grouped
reductions return no groups. Null-skipping Date reductions remain unsupported.
The new native reducers currently materialize their input.

`set_sorted(...)` is accepted as a pass-through hint: it preserves row order
and adds no sorting operation. Its declared sortedness is not yet forwarded to
native planning metadata; Ibex uses its existing ordering proofs or general
algorithms. Other `MapFunction` variants remain unsupported.

`unique(subset=None, keep="any", maintain_order=False)` is supported with
column-name subset keys and `keep="any"`, `"first"`, `"last"`, or `"none"`.
It retains all input columns and selects whole rows, including null payloads.
Null keys compare equal; repeated NaNs form one duplicate group, and signed
zeros compare equal. `keep="any"` chooses the first representative; output is
stable even when ordering is not requested. Subset/last/none and floating-key
cases currently use materialized native grouping. Empty subsets remain unsupported.

Row `slice(offset, length)`, `head`, `tail`, uniform `gather_every` projections
and reverse projections use a temporary native `seq()` column and positional
filters. Negative bounds resolve against the current stage's height; reverse
slices order the selected positions descending. Slices folded into sorting,
distinct, and scalar grouping are supported. Temporary columns are removed.
Mixed per-column row selections and nondefault scan-limit policies remain
unsupported. Polars' own LazyFrame indexing restrictions still apply before
translation; the independent API additionally supports full Python slicing.

Flat projections support `sort()` or `sort_by(...)` followed by `head`, `tail`,
or a literal `slice`. Multiple projected values can share the same keys,
directions, null placement, and slice. For example,
`trades.select(pl.col("price").sort_by("time", descending=True).slice(5, 10))`
uses native TopK to keep the fifteen latest rows and returns prices from the
sixth through fifteenth rows. Negative offsets count back from the end.
A `reverse()` after the sort reverses null placement and the order within
stable ties. A following `head(k)` can still use native TopK.

A select containing only `column.unique(maintain_order=...)` is translated to
a one-column projection and native distinct. Multiple independently sized
projection expressions and grouped list-valued uniqueness remain unsupported.

Equality joins support `inner`, `left`, `right`, `full`, `semi`, and `anti`;
`cross` joins are supported too. Keys must be scalar column names (including
composite keys). Null matching, suffixes, key coalescing and requested ordering
are adapted to Polars semantics; NaNs match NaNs and signed zeros compare equal.
Explicit ordering uses native row positions and a final sort. Semi/anti support
`none`, `left`, and `left_right` ordering. Both inputs and all later operations
execute within one native pipeline call, with separate prepared input bindings.

All three `join_asof` strategies use the native TimeFrame join. The index can be an
integer, Date, Datetime, Duration, or Time column, with one optional string or
integer grouping column. It supports strict or inclusive matches and
tolerances that Polars resolves to integral ticks. Date indices use signed
calendar days throughout, including dates outside the nanosecond timestamp range.
Forward matching takes the first eligible quote at or after the trade time.
Backward matching takes the last eligible quote at or before it. Nearest chooses the
closer quote, taking the later timestamp on a tie and the last duplicate there. All preserve
trade order across symbols. On resident quote batches, the adapter checks
ascending order across the non-null right keys, including across batch
boundaries. This follows Polars streaming. With sortedness checking enabled,
Polars in-memory can reject trailing null right keys. A null quote payload on
a valid key remains eligible for matching. For Parquet, sort on the time key or on
the group and time keys before joining. Computed join keys and nondefault cardinality validation are unsupported. The pinned visitor omits the validation option, so preparation
serializes the original plan metadata once to reject unsupported assertions.
This includes resident input serialization and can be a substantial one-time
cost; prepared collections cache the plan/bindings. Join benchmarks report
preparation separately from hot execution/export timings. Polars scheduling
hints are not forwarded to native scheduling.

Native substring uses bounded codepoint scans without an offset array. Paired
SF10 Q22 collections improve from 536 to 385 ms at eight threads and from
1,193 to 1,030 ms at one thread, with complete result equality. See the
[PDS-H performance summary](../performance.md#pds-h-through-ibexengine-scale-10) for measurements.
The complete 22-query suite has geometric-mean runtime ratios versus
streaming Polars of 1.10× at one thread and 1.37× at eight; versus in-memory
Polars, the ratios are 0.84× and 1.02×. Every measured result matches.
The later Q10 follow-up preserves original floating-key labels while enabling
streaming aggregation, improving paired medians 1,172 → 719 ms at eight
threads and 4,136 → 3,966 ms at one. The suite ratios above predate that change.

## Python functions (UDFs)

Polars runs `map_batches` and `map_elements` itself; IbexEngine cannot see
their functions, so such a plan is rejected. Write the UDF with
`ibex_polars.udf` instead, and IbexEngine runs it inside the native query:

```python
import ibex_polars

capped = ibex_polars.udf(lambda x: x.clip(-0.05, 0.05), pl.Float64)
lf.with_columns(capped(pl.col("ret")).alias("ret_capped")).collect(engine=engine)
```

- The function receives each argument as a `pl.Series` of the rows Ibex
  passes, nulls included, in the dtype Ibex holds the column in: Int8, Int16,
  UInt8, UInt16 and UInt32 arrive as Int64, Float32 as Float64 and Categorical
  as String. Datetime, Duration, Time and Decimal arguments are refused before
  the query runs. It returns one value per row: a `pl.Series` or anything
  `pyarrow.array` accepts.
- `x.to_numpy()` turns nulls into NaN, and a NaN result stays NaN (as with
  `map_batches`); prefer Series methods or `pl.Series(...).fill_nan(None)`.
- The return dtype is one of `pl.Int64`, `pl.Float64`, `pl.Boolean`,
  `pl.String`, `pl.Date` and `pl.Datetime("ns")`.
- `is_elementwise` means what it means for `map_batches`, and defaults to
  `False` likewise. By default the function is called once over all the rows
  the expression sees, so it may use other rows (`x - x.mean()`), and Polars'
  optimizer does not move filters past it. Polars would call such a function
  per group, so IbexEngine refuses it inside `group_by().agg()` and `over()`.
- `ibex_polars.udf(fn, dtype, is_elementwise=True)` declares that a row's
  result depends on that row alone and that concurrent calls are safe. Polars
  may then move filters past it, and IbexEngine may call it once per range of
  rows on several threads. Today a `with_columns` or `select` column that is a
  single such call with an Int64 or Float64 result is split.
- Constants go in through a closure or `functools.partial`.
- It works in `with_columns`, `select`, `filter` and aggregations, and its
  exception is raised from `collect()` as itself.
- The expression runs only on IbexEngine; a Polars engine reports so. A plan
  carrying it can be serialized, but only this process can run it: a plan read
  back in another process is refused before any data runs.

The expression is a Polars plugin function whose library is the native
`ibex_pyarrow` module; it carries only the UDF's id and a per-process token.
The first `ibex_polars.udf` call checks that this Polars still loads the
plugin and shows its expressions as expected. If it does not (after a Polars
upgrade, say), the call raises a `RuntimeError` naming the cause and the
supported version.

In one call over all the rows, a plain numeric column reaches the function
without a copy, so the crossing itself costs next to nothing; a categorical
column is decoded to String first. Split calls each get a copy of their rows.
NumPy releases the GIL inside its kernels, so elementwise calls on several
threads really overlap. Measured on 10M rows with `is_elementwise=True` on both
sides, `log1p(abs(x))` took 27 ms on IbexEngine against 22 ms on Polars
streaming at 8 threads (146 ms before splitting), and 34 against 40 ms in a
grouped sum; at 1 thread they took 150 and 149 ms. A function that does little
pays for splitting: an identity UDF costs about 6 ms over the query without it
at 8 threads, against nothing at 1 thread. A pure-Python function holds the GIL
and gains nothing from `is_elementwise=True`.

To compare a NumPy UDF run natively on IbexEngine with the same function under
Polars streaming `map_batches`, and to see the cost of one call into Python and
back, run from the repository root:

```sh
PYTHONPATH=build-release/python:python IBEX_CORES=1 POLARS_MAX_THREADS=1 taskset -c 0 .venv/bin/python python/bench_polars_udf.py
PYTHONPATH=build-release/python:python IBEX_CORES=8 POLARS_MAX_THREADS=8 taskset -c 0,2,4,6,8,10,12,14 .venv/bin/python python/bench_polars_udf.py
```

## Scope and preparation

Supported operations include resident DataFrame scans, local Parquet scans over files
with identical ordered schemas (including file lists, expanded globs and BytesIO inputs),
filters, projections, simultaneous row-local column updates, numeric sums/means, first/last reductions, non-null column counts, row counts,
frame-sized scalar repeats, distinct rows, row slices, equality/cross joins, forward, backward, and nearest as-of joins,
numeric inequality joins with a provably singleton input, filtered distinct
counts over integer/Boolean/string values, Unicode string slices with literal
offsets and nonnegative literal lengths,
column-key grouping and sorting. `is_in` takes a literal list, or an imploded
Series, of up to 65,536 values. Same-type integer, floating-point, string
and date haystacks with at least 16,384 distinct non-null values bind as a single native set. Temporal membership uses exact
nanoseconds when the visitor exposes them, and Decimal comparisons preserve scale.
A direct filter or single-column membership projection can also probe another
scalar column of the same supported type using `is_in(col.implode())`.
`cast(pl.Boolean)` of a number is `x != 0`, and `any()` / `all()` support both
the default null-skipping behavior and Kleene logic with `ignore_nulls=False`. Integer `//` and `%` round toward minus
infinity, as in Polars, through the native `floordiv` and `floormod`, exact over
all of Int64 (Polars' null for a zero divisor is added unless the divisor is a
nonzero literal); Float64 `//` and `%` are `floor(x / y)` and
`x - y * floor(x / y)`, which is how Polars computes them. Row functions include `coalesce`, `log` in a
literal base (computed as `ln(x) / ln(base)`, as Polars does; the vectorized
native `ln` can differ from Polars' in the last bit), `clip` with literal or column bounds,
`min_horizontal`, `max_horizontal` and `sum_horizontal` over Int64 or Float64
columns (minimum and maximum skip nulls and NaNs, as in Polars), Date `month`
and `day`, and `cum_sum`, `shift`, `diff` and `rank` over the whole frame as
well as inside `over`. `quantile` with a literal probability works on integer
and Float64 columns with every interpolation method (nearest, lower, higher,
linear, midpoint, equiprobable), globally, per group and in `over`; the result
is Float64, nulls are skipped and NaN counts as the largest value, as in
Polars. Float32 quantiles stay unsupported: Polars interpolates them in
Float32. Filter predicates can contain global reductions,
such as `pl.col("revenue") == pl.col("revenue").max()`. All reductions in a
filter read its current input, before any predicate is applied; a later filter
reduces its own input. Counting the rows such a filter keeps also works:
Polars rewrites `filter(x > x.mean()).select(pl.len())` into
`(x > x.mean()).sum()`, and the inner reduction is computed first. Deeper
nesting, and a reduction inside a grouped reduction, are refused. The complete
query still executes in one native call.
Supported resident
types are Int8, Int16, Int32, Int64, UInt8, UInt16, UInt32, Float32, Float64, Boolean,
String, Date and Categorical. Resident Time, Datetime and Duration columns are also
supported as described below. Numeric
coercion to Float64 and null predicates are supported. Scalar reductions inside `.over(...)` broadcast to the input rows in projections,
updates, and filters. Partition keys can be row expressions. Windows with matching
partition and ordering keys share a grouped native update. `order_by` accepts one or more keys, including computed row expressions.
Keys sort lexicographically with the requested direction and null placement.
Ties keep their input order. Windows also support zero-based row numbers with
`pl.int_range(pl.len())` and one-based row numbers with `pl.int_range(1, pl.len() + 1)`. Results return to their original row positions. Numeric columns
support forward cumulative sums (integer and Float64) and literal-offset shifts.
Scalar `sort_by(...).first()` and `.last()` can return a payload globally, per
group, or broadcast over a partition. For example,
`pl.col("price").sort_by("time", maintain_order=True).last()` picks the last input row at the latest
time, with the default nulls-first ordering. A null price on that row stays
null. When a reduction requests a single endpoint under one shared ordering,
Ibex can use native top-one selection. When endpoint expressions need different
orders over the same partition, Ibex compares the keys within each group and
returns the winning payload for each expression. A grouped aggregation can
emit one payload per group directly, while an `over` window broadcasts it
to every row. For a shared numeric order key without nulls and relatively few
groups, each worker retains the first group occurrence and the first and last
rows tied at each extreme. This also applies to paired
explicit `min_by` and `max_by`, which skip null keys.

Ranks support average, min, max, dense and ordinal ties. Unweighted fixed-size
sums and means support Boolean, integer, Float32 and Float64 columns, trailing
or centered frames, and `min_samples` from zero to the window size. Only
non-null observations count toward the minimum. Input NaNs and infinities age
out as the frame advances. Numeric extrema support trailing frames and positive
`min_samples`. All four operations work globally or per partition.

`rolling_rank` ranks the current row in its trailing or centered frame.
`rolling_rank_by` ranks it against every observation in the index interval,
including peers with the same index. Supported index types and durations
match indexed rolling sums. The interval must be closed on the right
(`closed="right"` or `"both"`). Both functions support the engine's numeric,
Boolean, Date, Time, Datetime and Duration columns, and work per partition with
`.over(...)`. A null value or index produces a null rank for that row.
Average ties produce Float64. Min, max, dense and random ties produce the
Polars index dtype. Pass `seed` for reproducible random ties.

To compare rolling performance on a resident frame of one million rows, run
the following commands from the repository root. Each query checks the Ibex
result against Polars streaming, then reports median collection time in milliseconds. Add `--rank` to measure
128-row average ranks, 4,096-row dense ranks, and 60-second average ranks.

```sh
PYTHONPATH=build-release/python:python IBEX_CORES=1 POLARS_MAX_THREADS=1 .venv/bin/python python/bench_polars_rolling.py
PYTHONPATH=build-release/python:python .venv/bin/python python/bench_polars_rolling.py
```

Polars' own `map_batches`/`map_elements` UDFs (use `ibex_polars.udf`, below),
computed grouping/sort keys, aggregate broadcasting in projections/updates other than row counts, expression top-k
operations, general inequality joins, other filtered aggregates, remote files, Enum, other numeric widths and nondefault scan
policies are outside this slice. An already-sliced resident source is valid.
Background, batch and async execution, lazy sinks, and sinks other than `sink_parquet` are not implemented.
Struct and list columns are intentionally outside the project scope.

Regex-mode `str.contains` supports literal fragments separated by `.*` and up
to 256 alternatives separated by `|`. A wildcard between fragments matches
zero or more characters up to a line feed. Ibex binds the literal fragments
once and matches them in its native workers. Literal substring searches use native LIKE with escaped
`%` and `_` characters. For general fixed patterns the adapter uses native RE2 for the
shared subset of Polars and RE2 syntax, including ordinary groups, anchors,
ASCII ranges and repetitions. ASCII patterns can use inline or scoped case-insensitive
matching, including `(?i).*FOO` and `(?i:foo)`, on Unicode input. The pinned
engines use different Unicode case tables for some non-ASCII pattern literals.
Use `IbexEngine(allow_re2_casefold=True)` to allow those patterns in searches and
replacements and use RE2’s Unicode case-folding rules. The adapter translates `\d`, `\w` and `\s` outside bracket expressions using
the pinned Polars Unicode character classes. Word boundaries such as `\b` are unsupported.
Search, extraction, and replacement accept pattern columns. Replacements can also
come from a column. `str.escape_regex` quotes regex metacharacters. `str.extract` returns null for an absent match or group.
`str.from_code_point` encodes integer code points as UTF-8. `str.to_integer`
accepts bases 2 through 36, including a base column, for integer result types
representable by native Int64.
`str.pad_start`, `str.pad_end`, and `str.zfill` support literal widths in Unicode
characters. All three `strip_chars` variants accept omitted, literal or per-row character sets.

To reproduce the warmed single-thread string-search comparison from the repository root, run

```bash
PYTHONPATH=build-release/python:python IBEX_CORES=1 POLARS_MAX_THREADS=1 .venv/bin/python python/bench_polars_string_search.py
```

`str.replace(..., literal=True)` and `str.replace_all(..., literal=True)` accept
fixed or per-row patterns and replacements. Replacement strings preserve dollar
signs. An empty pattern matches at UTF-8 code point boundaries, including both
ends. A null source stays null. With a fixed pattern and a replacement
column, Ibex follows Polars’ in-memory rules for null values and replacement
counts across the full column.
A fixed source and fixed pattern combined with a replacement column are
currently unsupported.

Narrow integers are Python-boundary types, not new native runtime variants.
Resident inputs widen once to Int64 during preparation; Parquet decoding
already uses Int64 storage. Arithmetic wraps modulo `2**bits` whenever the
Polars planner declares a narrow integer result, using its signed or unsigned
range. Wrapping happens before later comparisons, casts, divisions and
reductions, and results recover the declared Polars dtype at export. Sums of
Int8, Int16, UInt8 and UInt16 promote to Int64 and do not wrap at the input
width. Int32 and UInt32 sums wrap at 32 bits. Other mixed expressions also follow
the planner's result dtype. Safe widening casts and explicit integral casts
with `wrap_numerical=True` are supported. Checked or null-producing casts that
could overflow their destination range remain unsupported. UInt32 values widen to Int64 for resident tables and Parquet scans.
UInt64 inputs remain unsupported.

Float32 inputs similarly widen once to Float64 for execution, including
Parquet input. Ordinary arithmetic and reductions use Float64 intermediates and downcast
declared Float32 columns at the public result boundary. Rolling sums and means
use the rounding of their respective Polars kernels. This is an intentional
compatibility difference: cancellation, intermediate overflow/underflow, and
predicates can differ from Polars even when the final dtype is Float32. For
example, a Float32 input `x = 2**24` followed by `y = x + 1` and `y - x` yields
`1.0` here and `0.0` with Polars' intermediate Float32 rounding. Floating-point
group keys and explicit narrowing casts from Float64 to Float32 remain
unsupported. Float32-to-Float64 widening casts are supported.

Polars `Time` columns retain nanoseconds since midnight, including nulls.
They support sorting, grouping, comparisons between columns, subtraction
to a Duration, and rolling ranks. `.dt.hour()` through `.dt.nanosecond()`
extract clock components. `.dt.time()` also extracts the clock from naive
and UTC timestamps. Local Parquet scans read millisecond, microsecond and
nanosecond TIME fields. Native sinks write TIME(NANOS).

For a clock literal, cast the cutoff to physical ticks in the Polars
expression. Polars 2.2 exposes a bare Time literal to the plan visitor as
a Python `time` with only microsecond precision.

```python
from datetime import time

cutoff = pl.lit(time(9, 30)).cast(pl.Int64)
morning_session = trades.filter(pl.col("clock").to_physical() >= cutoff)
```

Resident Datetime and Duration columns use Int64 nanosecond ticks internally,
with their logical units and timestamp timezones retained in the plan schema
and restored at export. Conversion to nanoseconds is checked; values outside
the signed Int64 nanosecond range are explicitly unsupported (approximately
1677–2262 for timestamps, or ±292 years for durations). Nulls and nanosecond
column precision are preserved without Python datetime conversion.

Indexed rolling sums and means support Datetime indices with fixed elapsed-time intervals, Date indices with whole-day intervals, and Int32, UInt32 or Int64 indices with integer intervals. All four interval closures work, including on unsorted input, duplicate indices and within partitions. Calendar months and calendar days/weeks in timezones other than UTC remain unsupported.

Use `group_by_dynamic` on a sorted Datetime column to build fixed-width bars.
For example, this produces one row per symbol and occupied minute, retaining
trade order when timestamps tie.

```python
price = pl.col("price")
bars = trades.group_by_dynamic("timestamp", every="1m", group_by="symbol").agg(
    open=price.first(), high=price.max(), low=price.min(), close=price.last(),
    trades=pl.len(),
)
```

The index must be non-null and ascending within each partition. String and
integer partition keys, offsets, left- or right-closed buckets, all three label
choices, and `include_boundaries` are supported. The period must equal the
stride, with `start_by="window"`. Zoned elapsed-time grids align to the local
clock at the first trade in each partition and then advance by fixed intervals.
A local grid anchor crossing a timezone transition is explicitly declined.
Calendar-day widths are supported for naive and UTC timestamps.

The temporal subset covers projection/aliases, null checks, comparisons,
filters, sorting, grouping/row counts, min/max, and duration sums. Casts to finer
units are supported. Mixed-unit timestamp and duration comparisons use the
common unit chosen by Polars. Timestamps round down and durations truncate
toward zero, including before the Unix epoch and for negative intervals.
Subtracting two timestamps produces an elapsed duration. Adding or subtracting
a duration shifts a timestamp by elapsed time, including across daylight saving
transitions. Durations support addition, subtraction, multiplication and division
by supported integer or Float64 factors, and division by another duration for a
Float64 ratio. Operations use Polars' logical tick units. A result that cannot
be represented in signed Int64 nanoseconds is rejected at execution. For scalar
floating-point division and ratios with a scalar duration divisor, Polars can
use either direct division or multiplication by a reciprocal depending on batch
length. Ibex accepts results where both produce the same output value.
Standalone precision-losing unit casts, timezone changes, temporal means,
calendar arithmetic and overlapping dynamic windows remain unsupported.
Duration sums use native Int64 arithmetic and must remain within its nanosecond range.

Millisecond/microsecond timestamp literals and exact duration literals are
supported. Nanosecond timestamp literals reject explicitly because the pinned
Polars visitor converts them to microsecond-resolution Python datetimes.
Local Parquet scans support INT64-encoded timestamps in milliseconds,
microseconds, and nanoseconds. The native reader checks that each timestamp
fits in signed nanoseconds. Results retain the Polars unit and time zone,
including across files with matching schemas. Duration columns and legacy
INT96 timestamp reads remain unsupported.

Reuse the same Engine and lazy query for repeated analytics. Its bounded cache
(32 plans by default) retains translated plans and prepared resident inputs,
never results. Every collection executes again. Cache entries distinguish
optimization flags, are removed when the query is released, and are evicted
when the limit is reached. Separate lazy query objects currently prepare
inputs separately. `IbexEngine(cache_size=0)` disables retention.

Polars common-subplan `Cache` nodes retain their cache identities and lower to
shared native table bindings. Each shared subtree executes once per native
collection and is reused by its branches, including nested caches. Results
are released with that collection. This removes Q22’s duplicate customer work:
paired SF10 medians improve 379 → 214 ms at eight threads and 1,034 → 659 ms
at one thread, using identical native bridges.

`engine.prepare(query)` performs plan translation and input preparation without
executing the analytical query. It is optional; the first collection does it
automatically. Polars projection pushdown limits preparation to demanded
columns. Supported numeric Arrow buffers and categorical codes share input
ownership; string layouts, fragmented arrays and other layouts can require
copying. Categorical dictionary normalization changes the small dictionary,
while UInt32 codes are viewed as Int32 without copying the row-sized buffer.
Plain strings may be encoded once with Ibex's existing heuristic. Preparing
an in-memory table means adapting resident column buffers to Ibex, not reading
data from disk. Input buffers must remain immutable.

For BytesIO scans, the adapter stages the bytes captured by Polars in temporary
Parquet files. Cached plans reuse those files across collections. The files are
released when the last plan or active execution using them is released.
A scan row index counts original rows across all input files in order, starting
at the requested offset. Filtering and slicing preserve those positions.
Ibex accepts Polars’ Parquet parallel strategy settings and schedules reads
using its own worker pool. Plain-encoded categorical columns are unsupported.

Path-based Parquet plans retain paths, not loaded table contents. Every collection rereads
the file using Ibex; cached schemas assume the file's schema remains stable.
Schema changes require a new query/Engine. Polars may read file metadata during
planning. `engine.explain(query)` shows the generated Ibex source and prepares
inputs; Polars' own `query.explain(engine=engine)` shows its optimized plan.
Floating-point comparisons and sorting translate Polars' NaN total ordering.
Native evaluation releases the GIL while a query runs, so other Python threads
keep running and UDFs can be called from Ibex's worker threads. Queries still
run one at a time per process: a collect from another thread, or on another
engine, waits for the running query to finish. Translation and preparation
for one engine are serialized by that engine's lock. A UDF cannot start
another Ibex query; that raises a `RuntimeError`.

The implementation depends on private plan visitor APIs and requires exactly
Polars 2.2.0 and visitor version `(16, 2)`. Other versions fail explicitly. This
pin is an integration risk to resolve before distributing a general backend;
it is not a claim of full Polars compatibility.

Categorical result columns retain their Arrow dictionaries when passed to
Polars. This avoids decoding them into strings and recreating categories.
Polars may still validate/remap codes, and named category mappings receive
the required dtype correction. Columns declared as String retain String output.

## Validation and measurements

The [upstream compatibility harness](../conformance/README.md) runs pinned,
unmodified Polars tests and distinguishes supported queries, explicit
rejections, mismatches, and tests that never exercise Ibex. It is the growing
compatibility target; existing engine tests also cover ownership and execution
boundaries that upstream tests do not check.

```bash
PYTHONPATH=build-release/python:python .venv/bin/python python/test_ibex_polars.py
PYTHONPATH=build-release/python:python IBEX_CORES=1 POLARS_MAX_THREADS=1 \
  .venv/bin/python python/check_pdsh_engine.py \
  --pdsh-root ../polars-benchmark \
  --lineitem ../polars-benchmark/data/tables/scale-1.0/lineitem.parquet --in-memory
```

The runner invokes original upstream q01 and q06 without replacing imports or
expressions. It compares column types, values and ordered output against Polars
and verifies one native execution per query. Omit `--in-memory` for Parquet.
The focused suite checks null/empty behavior, simultaneous updates, category
types, caching, ownership, demand projection and failures without fallback.
CTest registers `ibex_polars_engine` when the pinned dependency is available.

See [the performance summary](../performance.md#resident-grouped-mean-through-ibexengine) for resident
grouped-mean timings.

Matched join timings, preparation costs, raw samples and reproduction commands
are in the [join performance summary](../performance.md#synthetic-joins-through-ibexengine).
