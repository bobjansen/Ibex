# Polars test suite completion

Status: open, written 2026-12-03 at `fd34f40c` (branch `polars-udf`).
Start here in a clean session. Harness rules: `python/conformance/README.md`.

## Goal

Run unmodified upstream Polars 2.2.0 tests through `IbexEngine` until, over the
wide selection below, there are **no mismatches** and **no in-scope first
blockers**, with the passing comparisons held in `required_pass_queries`.

Out of scope (not part of Ibex proper): integer widths other than Int64 as new
support (Int8–Int32, UInt8–UInt64, Int128, UInt128), Float32 and Float16, List
and Array columns and list-producing operations (`implode`, `list.*`), Struct,
Map, Enum, Object, Binary and extension types. Existing boundary widening of
narrow types stays and must keep passing.

Native column types today: Int64, Float64, String, Categorical, Date,
Timestamp, Bool, Decimal (`include/ibex/runtime/interpreter.hpp`).

## Recent progress

The work of 2026-12-01..03 took the pinned selection from 2,319 to 3,289
matching comparisons, zero mismatches. The selection also grew from 10 to 22
targets, so the two numbers are not the same denominator.

| Step | Required matches |
|---|---:|
| 12-01 baseline (10 targets) | 2,319 |
| quantiles, strings, projections, temporal comparisons and Parquet | 2,383 |
| duration arithmetic, fixed-width time buckets | 2,401 |
| backward as-of joins, Date keys | 2,744 |
| forward as-of joins, null keys across batches | 3,019 |
| native nearest joins (`fd34f40c`) | 3,289 |

Most of the gain came from as-of joins. They are now native for all three
strategies, so the large single blockers in the pinned selection are gone.

## Where it stands

| | Pinned (22 targets) | Wide survey (298 files) |
|---|---:|---:|
| Matching comparisons | 3,289 | 16,301 |
| Declined | 1,271 | 25,911 |
| ...out of scope by first blocker | 1,024 | 9,035 |
| ...in scope by first blocker | 247 | 16,876 |
| Mismatched comparisons | 0 | 550 |

Counts are first blockers per collected query. Parametrization inflates them,
and fixing one blocker exposes the next, including out-of-scope ones. Rank work
by distinct test functions as well as by comparisons.

The pinned selection's clean mismatch count says nothing about the rest of the
suite. The wide survey is the first thing to read.

## Reproduce

The wide survey covers `tests/unit/{operations,lazyframe,expr,functions,sql,
datatypes,dataframe}` and `tests/unit/test_schema.py`, default markers. All
files collect. It took about 10 minutes.

```bash
(cd .polars-upstream/py-polars && find tests/unit/{operations,lazyframe,expr,functions,sql,datatypes,dataframe} \
   tests/unit/test_schema.py -name 'test_*.py' | sort) > build/survey-wide/files.txt
args=(); while read f; do args+=(--select "$f"); done < build/survey-wide/files.txt
systemd-run --user --scope -q -p MemoryMax=12G -p MemorySwapMax=0 timeout 1800 \
  env PYTHONPATH=$PWD/build-release/python:$PWD/python .venv/bin/python -m conformance.run \
  --upstream .polars-upstream --report-dir build/survey-wide --hang-timeout 90 "${args[@]}"
```

The pinned run is the same command without `--select`. The run exits 1 while
there are mismatches. Local, ignored results of this survey:
`build/survey-wide/` (`report.json`, `analyze.py` for the scope filter and
themes), `build/survey-wide-order/` (`ordercheck.py`, a pytest plugin that
re-compares each mismatch ignoring row order), and
`build/native-asof-suite/report.json` (pinned). `conformance/declines.py`
buckets the pinned report; its buckets fit the wide one poorly.

## Step 1: mismatches (do these first)

The engine contract is "match or decline", so these outrank any new feature.

1. **Wrong answer, reproduced.** A tail slice of a Parquet scan loses its rows
   when no column is projected:
   `pl.scan_parquet(path).slice(-5, 5).select(pl.len())` over 10 rows gives
   Ibex 0, Polars 5. Same with buffers and `slice(-5, 10)`. The full-row
   collect of the same slice is correct, as are the non-negative offsets tried.
   Upstream: `lazyframe/test_projections.py::test_projection_pushdown_fastcount_27534`.
2. `RuntimeError: case: at least one arm must provide a non-NULL value`, 8
   comparisons in `sql/test_correlated_subqueries.py::test_correlated_subquery_general_condition`.
   An accepted plan fails mid-query. Not reduced yet.
3. `sql/test_strings.py::test_string_chr`: Polars raises
   `InvalidOperationError`, Ibex `TypeError('from_code_point requires an integer')`.
4. `operations/aggregation/test_aggregations.py::test_agg_invalid_same_engines_behavior[False-df13-sum-expr14]`:
   Ibex raises on `strict_cast(Null)`.
5. **Row order.** Re-comparing the 353 tests with frame mismatches: 434
   comparisons differ only in row order, 15 differ in content. The frame
   mismatch total was 537 in the survey and 449 in the re-run, so order varies
   between runs. They sit mostly in join tests (`test_join_fused_drop`,
   `test_join_order`, `test_join_pushthrough`, `test_join`, SQL joins).
   Not triaged: the likely cause is joins whose order Polars does not
   guarantee, but check each family for a final sort, `maintain_order` or SQL
   `ORDER BY` before calling it harmless. A real ordering bug would hide here.
6. The 15 content differences, read as tie choices but to be confirmed:
   `test_top_k_df` (12; two rows tie on a null `top_k` key and the engines keep
   different ones) and `test_get_shared_arg_max_same_row_streaming` (1; the test
   says any row of the group may be picked). The other 2 are item 1.
7. `lazyframe/test_query_monitoring.py` asserts Polars engine internals
   (observer calls, physical nodes). Leave it out of the targets.

**Needs the user's decision:** how to compare unguaranteed order. Today's only
mechanism is a per-test `unordered_tests` entry with a reason, and the README
rules out blanket sorting. Options: add entries per test; teach the probe to
compare unordered only when the plan has a join with unspecified order and
nothing later fixes it; or make Ibex reproduce Polars' order. Recommended: the
probe rule, if triage shows Polars itself is unstable there. Never weaken a
comparison to hide a content difference.

## Step 2: lock in what already passes

Add the wide-survey modules without mismatches to `targets` in
`upstream.json`, and their passing ordinals to `required_pass_queries`. Without
this, 13,000 passing comparisons have no regression guard. Exclude ordinals
whose result depends on unspecified order. Check the CI run time first. Fix the
README, which still says "ten test modules".

## Step 3: in-scope declines, pinned selection (247)

| Blocker | Comparisons | Notes |
|---|---:|---|
| As-of time key type | 45 | mostly Float64 keys (`test_join_asof_buffer_ordering_27619` alone is 38). Needs a decision, below |
| Time-bucket index / window options | 32 | 26 want a non-Datetime index (integer `"1i"`, Date); 6 overlapping or other closure |
| As-of ordering proof | 17 | 12 are an expected "not sorted" error through `set_sorted` + row index |
| Temporal / Boolean mean and median | ~15 | small and well defined |
| `explode` window mapping | ~12 | |
| Temporal literal precision (visitor) | 11 | Polars visitor limitation; probably stays |
| Casts (checked narrowing excluded) | ~11 | |
| `set_sorted` hint | 9 | cheap, and large in the wide survey |
| Sort / slice / gather / reverse in expressions | ~30 | |
| `rle_id`, `TruncDivide`, computed group keys, `clip` bounds, bitwise on integers, others | rest | |

## Step 4: in-scope declines, wide survey

| Theme | Comparisons | Test functions |
|---|---:|---:|
| Missing functions (see below) | 4,053 | 266 |
| Reductions, broadcasting, grouping | 1,307 | 205 |
| Joins: inequality (2,187 "at most one row"), computed keys (391), fused predicate (530), duplicate keys | 3,301 | 163 |
| Casts: temporal to non-temporal (295), to Float64/Int64 with options, to String, temporal precision loss, String to Decimal | 1,175 | 145 |
| `HConcat` plan node | 858 | 133 |
| Scans: row index (201), non-Parquet-buffer and non-local, IPC | 588 | 108 |
| Sort / slice / gather / top-k | 749 | 103 |
| Dynamic and rolling groups and windows | 849 | 92 |
| Ranges (`int_range`, date/datetime ranges, `linear_space`) | 568 | 72 |
| String functions (upper/lowercase, `strptime`, format, split) | 214 | 58 |
| Opaque / anonymous `MapFunction` | 141 | 55 |
| Temporal functions (time zones, truncate, date diff, week parts) | 199 | 37 |
| Literals | 175 | 44 |
| `set_sorted` hint | 1,183 | 10 |
| `MergeSorted` plan node | 968 | 24 |
| Recursive query | 50 | 14 |
| Unclassified | 525 | 121 |

The theme patterns are first-match regexes, so treat borders as approximate.
Large "missing function" counts: `index_of` 849, `interpolate` 719,
`skew`/`kurtosis` ~1,030, `has_nulls` 298, `drop_nulls` 67; also `fill_null`
across types (189), `abs`/`sum`/`mean`/`max` over more input types,
`trunc_rem`, `cum_min`/`cum_prod`, `approx_quantile`, `unique`, `negate`.

Suggested order, by reach per unit of work (a judgement, not measured):

1. `set_sorted` as a validated or ignored hint (check what Polars does when the
   hint is false), `has_nulls`, `drop_nulls`, upper/lowercase, Float64 casts.
2. `HConcat` and `int_range`/row index: broad, and they unblock many modules.
3. Type coverage of existing operations: `abs`, reductions over Boolean and
   temporal inputs, `fill_null`, broadcasting and mixed reduction/row
   expressions, computed group and join keys, computed sort keys.
4. Joins: inequality and fused-predicate joins, `MergeSorted`. Native
   engine work; plan it separately and benchmark.
5. Temporal casts and functions, dynamic/rolling variants.
6. Long tail per module: statistics, interpolate, `index_of`.

## Open scope questions for the user

- Float64 as-of keys and integer-index time buckets: TimeFrame indices are
  time-like. Extend native Ibex, adapter-only, or decline for good?
- `Time` dtype and nanosecond literals the visitor cannot expose: not native.
- IPC, NDJSON, cloud, Delta/Iceberg/Lance scans; non-Parquet sinks.
- Python UDFs / `map_batches`, recursive CTEs.
- Eager and Series-only tests never reach the engine (11,098 unexercised tests);
  assumed out of reach for this plan.

## Working rules

- Every optimization or operator lands on REPL, whole-script and
  `ibex_compile`; new syntax needs an example, SPEC.md and `docs/index.html`.
- Rebuild `build-release` (`ibex_pyarrow`) before a run; run
  `python/test_ibex_*.py` and `python/test_polars_conformance.py`; full `ctest`
  for parser/IR changes; interleaved A/B for hot paths (MEASURING.md).
- One commit per topic. Reproduce a mismatch and see the test fail before
  fixing it. Never mark an accepted mismatch as unsupported.
