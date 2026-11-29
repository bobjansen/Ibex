# IbexEngine: performance summary

Where `IbexEngine` (Polars queries run on Ibex) stands against Polars. The
PDS-H and h2o sections are measured against Polars 2.2.0, which `IbexEngine`
pins; the other sections were measured against Polars 2.0.0 and have not been
re-run. This replaces the per-change measurement diaries (`pdsh-performance.md`, `join-performance.md`,
`polars-engine-performance.md`, `q01-performance.md`,
`grouped-mean-performance.md`); the investigations behind each number live in
git history and the plans.

**Method.** Local i7-13700, Linux, Release build, CPU frequency locked at
3.2 GHz unless noted. The reference is Polars' streaming engine with
Categorical keys, re-run in the same sitting. Eight threads are pinned with
`taskset -c 0,2,4,6,8,10,12,14` (eight physical cores), one thread to one of
those cores, and both engines get the same budget (`IBEX_CORES` and
`POLARS_MAX_THREADS`). Every result is checked against Polars before timing.
Raw samples stay on the measuring machine; they are not versioned.

## Full suite at `136b9880` (2026-11-29)

All 77 cases passed validation on one and eight P-cores with Polars 2.2.0
and the 3.2 GHz frequency lock. Ratios below are geometric means of per-case
IbexEngine time divided by Polars streaming time. Preparation is outside the
timed collections. H2O uses each query's minimum of five runs after warmup.
PDS-H uses medians over six interleaved rounds.

| Suite | Cases | 1 core ratio | Ibex faster | 8 cores ratio | Ibex faster |
|---|---:|---:|---:|---:|---:|
| H2O groupby, 10M rows, five data shapes | 50 | 0.45× | 45/50 | 0.61× | 41/50 |
| H2O joins, 10M rows | 5 | 0.78× | 4/5 | 1.10× | 2/5 |
| PDS-H, scale 10 | 22 | 0.92× | 15/22 | 0.95× | 12/22 |

The PDS-H checkout was `401908a3` with the Q16 prefix correction
`str.starts_with("MEDIUM POLISHED")` applied for both engines. Across the
22 queries the summed medians were 43.30 s for Ibex and 48.27 s for Polars
on one core, and 6.61 s and 6.95 s on eight. Q16 took 85.7 ms and 64.8 ms
on eight cores. H2O groupby Q10 was slower in Ibex on all five data shapes
on both core budgets.

### Sorting fixtures and resident sort throughput

At the same revision, all 636 frame-producing queries in the pinned
`test_sort.py` were run through native Polars (each test's selected engine),
prepared IbexEngine collection and direct execution of the same generated
Ibex source and bindings. Each query ran once in each of the six possible
timing orders after warmup. Direct execution includes the native bridge
and returns Arrow. On eight cores the geometric mean relative to Polars
was 1.35× through IbexEngine and 0.68× through the direct route. Separate
instrumentation found a median 66 µs converting the result to Polars and
24 µs looking up the prepared plan.

The 128 mixed sorted-first/last queries were slow on both routes (4.72×
public, 3.37× direct). For 96 of them the generated plan contained 24 order
clauses, including row-order restores. A separate resident benchmark used
one million rows with a randomly permuted Int64 key, 256 groups and a Float64
payload. Warm public collection medians on eight cores, in milliseconds:

| Query | IbexEngine | Polars streaming |
|---|---:|---:|
| Sort by key | 10.8 | 18.7 |
| Sort by group and key | 15.2 | 29.0 |
| Top 32 by key | 0.98 | 1.11 |
| First and last payload by key in each group | 24.4 | 2.44 |

The grouped endpoint query lowered to a full sort followed by a grouped
first/last reduction. Direct execution took 24.6 ms.

At `eedeab92`, the runtime scans each worker's input range once for the
first and last payload rows under a shared sort key. It gathers and sorts
the candidate rows to preserve tie and group order. The same million-row
query, `group_by("g").agg(first=x.sort_by("k").first(), last=x.sort_by("k").last())`,
gave the following warm collection medians in milliseconds. The before and
after builds ran in ABBA order, with eight alternating collections per engine
in each process. The Polars column uses the runs paired with the new build.

| P-cores | Ibex before | Ibex after | Polars streaming |
|---:|---:|---:|---:|
| 1 | 51.07 | 4.49 | 9.55 |
| 8 | 24.72 | 1.66 | 2.03 |

Group cardinality matters. With 100,000 rows drawn from 100,000 possible
groups, the runtime falls back to the full sort. On eight cores this took
26.35 ms against 25.61 ms before and 2.24 ms for Polars.

Across the 636 upstream sorting comparisons, the eight-core geometric mean
Ibex/Polars time ratio was 1.36× through the adapter and 0.69× direct.
The 128 mixed-order endpoint comparisons measured 4.70× and 3.37×.
Their generated plans still perform separate sorts for different orders.

### Mixed-order grouped endpoints

At `0bd5a066`, independent endpoint expressions over the same partition
share group discovery. Each expression scans the group's rows under its own
lexicographic order. Of the 128 comparisons in upstream
`test_sort_first_last_to_total_min_max`, 96 went from 24 order clauses to
zero. The other 32 use trailing rolling windows and already had zero sorts.

The table gives geometric mean **before/after speedup** on matched queries,
using `ab08eb37` as the baseline and six timing orders per query after warmup.
Direct execution uses the generated Ibex source and returns Arrow.

| Upstream sorting comparisons | 1 P-core, adapter | 1 P-core, direct | 8 P-cores, adapter | 8 P-cores, direct |
|---|---:|---:|---:|---:|
| 96 previously issuing 24 order clauses | 5.11× | 7.80× | 4.89× | 7.31× |
| All 128 mixed endpoints | 3.41× | 4.67× | 3.30× | 4.44× |
| All 636 sorting comparisons | 1.31× | 1.39× | 1.28× | 1.36× |

Across all 636, the new eight-core Ibex/Polars time ratio was 1.10× through
the adapter and 0.53× direct. The 32 rolling comparisons changed by less
than 2% on either budget.

For an explicit `group_by("g").agg(lo=x.min_by("k"), hi=x.max_by("k"))`,
the scale check used one million rows, 256 random Int64 groups, a permuted
unique Int64 order key and a Float64 payload. Each build ran twice in ABBA
order with seven interleaved warm collections per process, pinned at 3.2 GHz.
The Polars medians below come from runs paired with the new adapter.

| P-cores | Ibex before, ms | Ibex after, ms | Polars streaming, ms |
|---:|---:|---:|---:|
| 1 | 301.36 | 88.08 | 9.41 |
| 8 | 109.59 | 27.01 | 2.32 |

Cold first collection on eight cores, including preparation, took 144 ms
before and 42 ms after across two fresh processes per build. In a separate
warm run, the adapter took 26.09 ms, direct execution took 25.72 ms and
Polars streaming took 2.24 ms. The native grouped update broadcasts two
million payload values before a second aggregation reduces them to 256 rows.
A corresponding native operator profile spent 14.7 ms on that grouped update
and 7.3 ms on the final aggregation.

A separate 15-repeat interleaved native group-aggregation control on one core
measured median by symbol 1.7% slower and quantile by symbol 2.2% slower
than the baseline. Standard deviation changed by 0.1%.

A follow-up isolated executable layout. The aggregate object file was
byte-identical in the two builds. Relinking the earlier binary with 4,256
bytes of unused padding placed its aggregate function at the same address as
the later binary. Twelve balanced one-core rounds gave the following medians
in milliseconds.

| Control query | Earlier binary | Earlier binary with padding | Later binary |
|---|---:|---:|---:|
| Median by symbol | 53.35 | 54.46 | 54.66 |
| Quantile by symbol | 46.56 | 47.54 | 47.59 |

Moving the unchanged code reproduced most of both gaps. These two queries
read the prices table directly and do not invoke a grouped endpoint.

### Direct output for grouped endpoints

When the final aggregation takes the broadcast payloads by the same keys,
Ibex can write the winners directly in group order. This removes two
million intermediate payload values in the million-row `min_by`/`max_by`
pair above. For a single integer, string or categorical group key and one
shared numeric order key without nulls, workers can first prune to a few
candidate rows per group. Keeping both ends of ties and the first occurrence
of each group preserves stable ordering. The general group scan handles
multiple sort keys and cases where pruning would retain too many rows.

The same resident benchmark, pinned at 3.2 GHz, compared `3fbfd467` with
the direct reduction at `de1b0254`. Each release build ran twice in ABBA order,
with seven alternating warm collections per process and exact output checks.
Polars streaming times are from the new build's paired runs.

| P-cores | Ibex before, ms | Ibex after, ms | Polars streaming, ms |
|---:|---:|---:|---:|
| 1 | 89.97 | 3.86 | 9.38 |
| 8 | 26.72 | 1.93 | 1.93 |

Fresh-process first collection, including preparation, fell from 40.34 to
8.00 ms on eight cores. The existing shared-order `sort_by(k).first()/last()`
query went from 1.83 to 1.51 ms. Larger group counts still matter: for
100,000 rows drawn from 10,000 possible integer groups, paired extrema took
8.36 ms versus 1.67 ms for Polars on eight cores.

With one million rows and 256 string symbols, the eight-core paired extrema
took 2.18 ms against 23.29 ms before and 2.99 ms for Polars. Adding a desk
column to the grouping keys, with each symbol assigned to one desk, kept the
same 256 output rows. That query took 10.55 ms against 32.11 ms before and
2.70 ms for Polars. It takes the general multi-key group scan.

Across all 636 upstream sorting comparisons, eight-core adapter timings
changed by less than 1% on geometric mean. The resulting Ibex/Polars time
ratios were 1.11× via the adapter and 0.52× direct. The one-core native
group-aggregation controls changed by +0.44% for median, +0.25% for
quantile and +0.06% for standard deviation in 15 interleaved runs.

## PDS-H through `IbexEngine` (scale 10)

Upstream `polars-benchmark` query functions, unchanged, on upstream-generated
Parquet. Ibex/Polars-streaming medians against Polars 2.2.0, 2026-11-28
(`f6fb69f4`, locked at 3.2 GHz), six interleaved rounds; all 22 answers match
at both budgets.

| Query | 8 threads | 1 thread | Query | 8 threads | 1 thread |
|---|---:|---:|---|---:|---:|
| Q01 | 0.96 | 0.84 | Q12 | 0.97 | 0.96 |
| Q02 | 1.00 | 1.06 | Q13 | 0.81 | 0.68 |
| Q03 | 0.99 | 0.94 | Q14 | 1.07 | 0.96 |
| Q04 | 1.04 | 1.17 | Q15 | 1.03 | 0.96 |
| Q05 | 1.04 | 0.97 | Q16 | 1.40 | 1.12 |
| Q06 | 0.89 | 0.91 | Q17 | 1.00 | 1.06 |
| Q07 | 1.04 | 0.94 | Q18 | 0.64 | 0.54 |
| Q08 | 1.05 | 0.99 | Q19 | 1.00 | 1.04 |
| Q09 | 1.12 | 1.01 | Q20 | 0.84 | 0.84 |
| Q10 | 0.81 | 0.76 | Q21 | 1.18 | 1.01 |
| Q11 | 0.71 | 0.75 | Q22 | 1.05 | 1.19 |

Geometric mean **0.97× at 8 threads** (faster on 10/22; summed medians 6.50 s
against 6.71 s) and **0.93× at 1 thread** (14/22; 41.9 s against 46.4 s).
The largest gaps at 8 threads are Q16 (1.40×, 84 ms against 60), Q21 (1.18×),
Q09 (1.12×) and Q14 (1.07×); at one thread Q22 (1.19×), Q04 (1.17×) and Q16
(1.12×).

The ratios rose from 0.92× and 0.88× because Polars got faster, not Ibex
slower. Polars 2.1.0 and 2.2.0 streaming alone, same sitting and lock, ABBA
order, six samples each: 2.2.0 is 0.95× of 2.1.0 at 8 threads and 0.95× at one,
most on Q16 (0.80×), Q20 and Q21 (0.88×), Q09 and Q12 (0.91×). Scaled by that,
today's ratios are 0.92× and 0.88× against 2.1.0, the 2026-11-26 values
(`c317ea77`, against 2.1.0, frequency not locked). Earlier: 0.91× and 0.87× on
2026-11-22 (`b0070d41`, 2.1.0, locked), 0.93× and 0.88× on 2026-11-07
(`075948ae`, 2.0.0).

For the native hand-written Ibex queries against Polars and DuckDB on AWS,
see the [published benchmark snapshot](../benchmarking/aws/README.md#published-benchmark-snapshot).

## h2o groupby through `IbexEngine`

The h2o db-benchmark's Polars groupby queries, unchanged, on resident 10M-row
frames: `G1_1e7_*` with K groups per id column, one dataset with 5% nulls and
one pre-sorted. Ibex/Polars-streaming ratios of each question's minimum over
five runs after a warmup, against Polars 2.2.0, 2026-11-28 (`d124a577`,
locked at 3.2 GHz); every answer validated. Each cell is **8 threads / 1
thread**.

| Question | K=1e2 | K=1e2, 5% NA | K=1e2, sorted | K=1e1 | K=2e0 |
|---|---:|---:|---:|---:|---:|
| q1 sum v1 by id1 | 0.29 / 0.17 | 0.53 / 0.37 | 0.65 / 0.51 | 0.42 / 0.18 | 0.38 / 0.24 |
| q2 sum v1 by id1:id2 | 0.52 / 0.26 | 0.66 / 0.51 | 0.59 / 0.37 | 0.37 / 0.17 | 0.37 / 0.19 |
| q3 sum v1 mean v3 by id3 | 0.74 / 0.40 | 0.77 / 0.49 | 0.74 / 0.40 | 0.69 / 0.36 | 0.95 / 0.50 |
| q4 mean v1:v3 by id4 | 0.59 / 0.36 | 0.71 / 0.52 | 0.55 / 0.37 | 0.67 / 0.36 | 0.79 / 0.49 |
| q5 sum v1:v3 by id6 | 0.65 / 0.42 | 0.80 / 0.50 | 0.71 / 0.42 | 0.76 / 0.51 | 0.98 / 0.70 |
| q6 median v3 sd v3 by id4 id5 | 0.52 / 0.50 | 0.62 / 0.53 | 0.53 / 0.51 | 0.34 / 0.52 | 0.38 / 0.73 |
| q7 max v1 - min v2 by id3 | 0.99 / 0.51 | 1.03 / 0.60 | 1.03 / 0.52 | 0.94 / 0.52 | 1.07 / 0.72 |
| q8 largest two v3 by id6 | 0.28 / 0.43 | 0.29 / 0.53 | 0.30 / 0.44 | 0.12 / 0.27 | 0.06 / 0.17 |
| q9 regression v1 v2 by id2 id4 | 0.59 / 0.39 | 0.67 / 0.48 | 0.67 / 0.40 | 0.83 / 0.37 | 0.99 / 0.42 |
| q10 sum v3 count by id1:id6 | 1.11 / 1.09 | 1.24 / 1.26 | 1.20 / 1.14 | 1.16 / 1.26 | 1.21 / 1.14 |
| **geomean** | **0.58 / 0.41** | **0.69 / 0.55** | **0.66 / 0.48** | **0.54 / 0.38** | **0.56 / 0.45** |

Ibex is faster on 42 of the 50 eight-thread cells and 45 of the 50 one-thread
cells. The consistent loss is q10, a sum and count keyed by all six id
columns (1.11–1.26× at both budgets); q7 is level at eight threads
(0.94–1.07×). q8 (the two largest values per group) is where Ibex gains most.
Polars 2.2's `corr` is null for a group without a complete pair and NaN
wherever else it is undefined; Ibex matches that with the native
`corr_or_nan`, which keeps q9 on the fused paired pass (a separate check
aggregate made it 4–8× slower). On 2026-11-26 (`c317ea77`, Polars 2.1.0,
frequency not locked) the eight-thread geomeans were 0.59–0.72×; against
Polars 2.0.0 on 2026-11-08 (seven questions) they were 0.75–1.22×.

## h2o joins through `IbexEngine`

`J1_1e7_NA_0_0`, a 10M-row `x` joined to small / medium / big tables, same
run and method as the groupby table:

| Question | 8 threads | 1 thread |
|---|---:|---:|
| q1 small inner on int | 1.49 | 1.00 |
| q2 medium inner on int | 1.48 | 1.11 |
| q3 medium outer (left) on int | 0.75 | 0.56 |
| q4 medium inner on factor | 1.32 | 0.94 |
| q5 big inner on int | 0.84 | 0.49 |
| **geomean** | **1.13** | **0.78** |

The small and medium inner joins still lose at eight threads, by 10–14 ms
each (q1: 39.2 ms against 26.3). Ibex's probe is cheaper than Polars', but
the result is built in two serial steps: the native join (~18 ms) gathers the
right columns and returns left row numbers, then Polars filters the original
frame's left columns (~18 ms). Most of the extra CPU is the right-column
gather and converting the result (`cat.to`'s category check, and `v2`'s f64 to
f32 cast, since Ibex has no Float32). Against Polars 2.1.0 these were 1.60,
1.50 and 1.43× on 2026-11-26 and 1.45, 1.35 and 1.29× on 2026-11-22; the
adapter of 11-22 measures the same as 11-26's, so that spread is run-to-run
variation, not a regression. The left join (q3) has won since the
streaming left join landed (it was 1.43× on 11-10). Status, mechanisms and how
to measure: [plans/polars-engine-join-gap.md](../plans/polars-engine-join-gap.md).

## Synthetic joins through `IbexEngine`

Seeded resident inputs (1M left rows), default threads (24), medians of 12
alternating repetitions; collection includes conversion to a Polars
`DataFrame`, plan preparation excluded:

| Join | Polars ms | `IbexEngine` ms |
|---|---:|---:|
| Integer inner | 5.60 | 5.57 |
| Left | 5.90 | 7.60 |
| Full | 8.17 | 18.23 |
| Semi | 1.86 | 1.36 |
| Anti | 2.24 | 1.39 |
| Many-to-many | 1.50 | 2.91 |
| Composite keys | 8.82 | 9.43 |
| Categorical keys | 2.90 | 6.75 |
| Cross | 0.63 | 1.03 |

At one thread Ibex led on the unique-key inner join (1.6×), semi/anti
(~2.5×) and many-to-many (1.1×). These predate the 11-10 conversion work
above, which targets the categorical and full-join gaps. Driver:
`python/bench_polars_joins.py`.

## Resident grouped mean through `IbexEngine`

Mean price by symbol and day on resident categorical inputs (`prices_multi`
shape: 252 symbols, four days, 1,008 groups), warm collection medians,
2026-10-12 (WSL2, before the native-box move):

| Rows | Cores | `IbexEngine` | Polars streaming |
|---:|---:|---:|---:|
| 1M | 1 | 2.39 ms | 5.77 ms |
| 1M | 8 | 1.62 ms | 3.02 ms |
| 16M | 1 | 26.39 ms | 85.90 ms |
| 16M | 8 | 9.43 ms | 14.52 ms |

The benchmark page's historical 21.6× for this workload came from an older
machine, older engines and plain string keys; it is not a claim for
`IbexEngine`. Driver: `python/bench_mean_by_symbol_day.py`.

## Rerunning

Build the complete Release tree first (`cmake --build build-release -j6`),
then, with `PYTHONSAFEPATH=1 PYTHONPATH=build-release/python:python` and the
pinning above:

- PDS-H: `.venv/bin/python python/bench_pdsh_engine.py --out <file>.json`
- h2o joins: `.venv/bin/python python/bench_join_gap.py --out <file>.json`
- synthetic joins: `.venv/bin/python python/bench_polars_joins.py --out <file>.json`
- grouped mean: `.venv/bin/python python/bench_mean_by_symbol_day.py --rows 16000000 --iters 12 --out <file>.json`
- the full Polars-engines suite: `python/bench_polars_engines.sh`, summarised
  by `python/summarize_polars_engines.py`

Use `IbexEngine(cache_size=0)` for an engine that must not reuse a prepared
plan, and never compare against a Polars number from an earlier sitting.

### Group-by adapter and runtime costs

At `945795b4`, the pinned upstream `test_group_by.py` produced 486 timed
frame comparisons. The median result had five rows, and 384 comparisons
came from `test_group_by_first_last`. Each comparison used a prepared engine
and all six timing orders for Polars, public Ibex collection and direct Ibex
execution of the same source and bindings. Direct execution returns Arrow.
The ratios below are geometric means of per-query time ratios against the
Polars engine requested by each fixture.

| P-cores | Public Ibex / Polars | Direct Ibex / Polars | Median paired public minus direct |
|---:|---:|---:|---:|
| 1 | 1.48× | 0.46× | 284 µs |
| 8 | 1.20× | 0.38× | 278 µs |

On a separate Int32 first-value query with 60 input rows and five groups,
200 warm eight-core samples gave 414 µs for public collection, 159 µs
for direct execution and 217 µs to convert its Arrow result to the
declared Polars frame. A cached preparation lookup took 35 µs.

For the million-row endpoint fixture, a control replaced the paired
`min_by` and `max_by` with a Float64 sum over the same input. The desk
is derived from the symbol, so both groupings yield 256 groups. Each
reported eight-core median includes 18 warm collections per route.

| Group keys | Aggregation | Public Ibex, ms | Direct Ibex, ms | Polars streaming, ms |
|---|---|---:|---:|---:|
| symbol | endpoints | 2.63 | 2.01 | 4.59 |
| desk, symbol | endpoints | 17.29 | 17.70 | 4.34 |
| symbol | sum | 1.27 | 0.70 | 3.51 |
| desk, symbol | sum | 3.27 | 2.44 | 5.44 |

The runtime enables early endpoint candidate selection only for one grouping
key. With two keys it assigns group IDs and builds grouped row lists for
the full input before selecting the endpoint payloads. The two-key sum
uses the aggregate path and shows a smaller increase.

### Composite group keys for ordered endpoints

At `6984e387`, each worker retains the first row and both ends of tied
extrema for each pair of grouping keys in its range. This reduces the rows
passed to final group discovery and preserves first-appearance order.
The runtime compares both key components on a lookup collision. Pairs with
a validity bitmap, groups of three or more keys and high-cardinality inputs
use the existing grouping path.

The benchmark compares `ce132936` with `6984e387` on one million resident
rows. With NumPy seed 771, draw symbol IDs uniformly from 0 through 255,
derive desk as the ID modulo five, permute the row numbers for the order
key and draw a standard normal Float64 payload. Group by desk and symbol,
then select the payload at the minimum and maximum order keys. Each build
ran twice in ABBA order. The table reports the mean of the two process
medians, each measured over 18 warm collections per route. The streaming
times are from the runs paired with the new build.

| P-cores | Public Ibex before, ms | Public Ibex after, ms | Direct Ibex after, ms | Polars streaming, ms |
|---:|---:|---:|---:|---:|
| 1 | 57.60 | 7.66 | 7.07 | 12.41 |
| 8 | 13.40 | 3.47 | 2.85 | 2.73 |

Grouping only by symbol took 3.09 ms on one core and 1.93 ms on eight,
down from 4.03 and 2.20 ms. The small dictionary lets Ibex index an
endpoint slot directly by code. The eight-core two-key sum control took
1.80 ms before and 1.85 ms after.

At the composite-key commit `092302ea`, a second fixture drew the two
keys independently over 100,000 rows. For
four desks and 256 possible symbols, public eight-core collection went
from 3.47 to 2.00 ms with string symbols, and from 2.45 to 1.61 ms with
integer symbols. With four desks and 32,768 possible symbols, integer,
string and categorical key timings each stayed within 4% of baseline.

### Arithmetic fixtures and narrow integer addition

At `aa8f7460`, the pinned Polars arithmetic module produced 177 matching
query comparisons and 179 unsupported comparisons. The timing harness
measured the 133 frame-producing comparisons, including 59 collections of
resident frames without arithmetic (primarily the expected frames in
upstream assertions). With those 59 omitted, Ibex won 67 of 74 on eight
P-cores. The following ratios are geometric means of per-comparison public
Ibex collection time divided by the Polars time for the engine selected by
the test.

| P-cores | Before at `fc2896f1` | After | Ibex wins before | Ibex wins after |
|---:|---:|---:|---:|---:|
| 1 | 1.47× | 0.72× | 26 / 133 | 122 / 133 |
| 8 | 1.46× | 0.71× | 24 / 133 | 124 / 133 |

Preparation was outside the timer. Baseline and final builds ran in ABBA
order. For each fixture, each process measured all six orders of public
collection, direct Ibex execution and native Polars collection. Ibex now
reads the current optimizer flag values using a cached attribute list and
converts small single-column numeric results directly to a Polars Series
with the declared type.

For the scale check, add two resident columns of one million independent
values. With NumPy seed 713, draw Int8 and Int32 uniformly across their full
ranges, Int64 from the interval from −2³² inclusive to 2³² exclusive, and
Float64 from a standard normal distribution. The benchmark checks exact
equality with Polars streaming and times all 24 orders of the three execution
routes and standalone conversion. Entries are means of two process medians
in milliseconds on eight P-cores.

| Output | Public Ibex before | Public Ibex after | Direct Ibex after | Conversion alone | Polars streaming |
|---|---:|---:|---:|---:|---:|
| Int8 | 1.982 | 0.887 | 0.360 | 0.477 | 0.172 |
| Int32 | 1.853 | 0.874 | 0.369 | 0.484 | 0.195 |
| Int64 | 0.353 | 0.332 | 0.241 | 0.076 | 0.334 |
| Float64 | 0.342 | 0.333 | 0.229 | 0.065 | 0.321 |

Ibex uses Int64 intermediates and wraps narrow arithmetic at expression
boundaries. The numeric expression kernel now vectorizes signed remainder
by a positive power-of-two scalar, the operation used by that wrapping.
On one P-core, public Int8 collection fell from 10.33 to 3.88 ms and Int32
from 9.94 to 3.96 ms. Narrowing the result back to its declared type took
about 2 ms on that core.

### Row-mapped `over` windows

The pinned `test_over.py` module exercised 43 query comparisons, with 23
matching frames and 20 unsupported queries. Twelve of the 23 timed queries
use an ordered literal or cumulative maximum of a literal, on zero or two
rows. Across all 23, the geometric mean of per-query public Ibex time
divided by the fixture's Polars time fell from 0.76× at `363de04f` to 0.63×
at `b9515620` on eight P-cores. Ibex won 21 comparisons, up from 15.

The larger fixture uses one million rows, with 256 random Int64 groups, a
permutation of the row numbers for order, and Float64 prices drawn as
integers from 1 through 99,999 (NumPy seed 713). Each process checks exact
frame equality, then measures all six orders of prepared public collection,
direct Ibex execution and Polars streaming. The table reports the mean of
the two process medians in milliseconds from ABBA runs on eight P-cores.

| Window | Public Ibex before | Public Ibex after | Direct Ibex after | Polars streaming |
|---|---:|---:|---:|---:|
| Ordered Float64 literal | 24.65 | 0.95 | 0.67 | 13.37 |
| First price by order | 37.80 | 9.40 | 8.95 | 15.24 |
| First price and first order value | 45.57 | 12.84 | 12.88 | 16.35 |
| Standard deviation of group maximum over the same group | 13.36 | 12.95 | 13.26 | 17.88 |
| Price difference ordered by row key and group | 36.51 | 36.54 | 36.90 | 17.86 |
| Mean price over group | 6.88 | 6.63 | 6.56 | 2.80 |

For a literal, an update broadcasts the value at the original input height.
An independent ordered first or last now compares keys within each group
and broadcasts the winning payload. Nested ordered stages can still reuse
their sort. On one P-core the first-price query fell from 113.08 to 33.31 ms,
against 66.71 ms for Polars. A separate 100,000-row last-price check used
one, 256 and 50,000 possible groups with tied order keys, both shuffled and
already sorted. All six cases improved and matched Polars exactly.

### Ordered price differences within groups

For a standalone Float64 `diff().over("g", order_by=...)`, Ibex sorts row
indices within each group and writes each difference to the original row.
This removes both the full-table sort and the sort that restored input order.
It applies to a one-row lag with Int64 or Int64-backed temporal order keys.
A partition column in the ordering is constant within each group.

The table shows elapsed milliseconds for one million rows and 256 groups.
The price and group assignments are seeded random values. The row key is a
permutation, and the independent second-key case orders first by a key with
5,000 possible values, then by the row key to break ties.

| P-cores | Order keys | Ibex before | Ibex after | Direct execution after | Polars streaming |
|---:|---|---:|---:|---:|---:|
| 8 | Row key, group | 36.36 | 11.71 | 10.61 | 17.40 |
| 8 | Row key | 33.61 | 12.03 | 11.15 | 15.29 |
| 8 | Two independent keys | 38.08 | 13.82 | 13.43 | 18.36 |
| 1 | Row key, group | 116.84 | 44.81 | 45.48 | 92.79 |
| 1 | Row key | 107.78 | 43.75 | 42.73 | 70.33 |
| 1 | Two independent keys | 125.63 | 58.69 | 58.69 | 97.66 |

Release builds at `3782fcb3` and `3c22b6ee` ran in before/after/after/before
order. Each entry is the mean of two process medians. Each process checked
the public result against Polars exactly, then timed all six permutations
of prepared public execution, direct Ibex execution, and Polars streaming.
The eight-core runs used CPUs 0, 2, 4, 6, 8, 10, 12 and 14. At 100,000 rows
on the same eight cores, the row-key-plus-group case fell from 6.31 to
1.80 ms, against 2.28 ms for Polars streaming.

### Full pinned fixture benchmark after the ordered-diff change

The Release rerun at `c22c650a` timed the same 2,158 frame-producing
comparisons as the saved run at `136b9880`. Both used the ten modules in
`python/conformance/upstream.json`. Each query used its fixture's requested
Polars engine. The harness prepared Ibex separately, warmed both engines,
then alternated execution order for six timed collections per engine.
The median result had five rows.

| P-cores | Previous Ibex/Polars | Current Ibex/Polars | Previous Ibex wins | Current Ibex wins |
|---:|---:|---:|---:|---:|
| 1 | 1.461 | 1.169 | 643 | 819 |
| 8 even | 1.267 | 0.998 | 732 | 968 |

Ratios are geometric means of the per-query median time ratios. The eight-core
result reached parity across these fixtures. Group-by had the largest remaining
eight-core ratio, 1.329 across 486 queries. Sorting reached 1.076 across 636,
arithmetic 1.004 across 133, and ordered and unordered `over` fixtures together
reached 0.786 across 23. These figures compare two separate benchmark sessions
and include all intervening changes.
