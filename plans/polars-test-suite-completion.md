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
| Matching comparisons | 3,289 | 15,797 |
| Declined | 1,271 | 25,987 |
| ...out of scope by first blocker (before the step 1 fixes) | 1,024 | 9,035 |
| ...in scope by first blocker (before the step 1 fixes) | 247 | 16,876 |
| Mismatched comparisons | 0 | 569 (559 order only) |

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
`build/survey-wide2/` (`report.json`, `content.py` listing the mismatches that
are not order only), `build/survey-wide/analyze.py` (scope filter and themes,
reads the earlier report), and
`build/native-asof-suite/report.json` (pinned). `conformance/declines.py`
buckets the pinned report; its buckets fit the wide one poorly.

## Step 1: mismatches (done except the order decision)

Fixed on 2026-12-03, each with a test:

* `head`/`tail` lost the row count of a table with no columns, so a Parquet
  tail slice counted zero rows (a native bug).
* A conditional whose arms are both null failed mid-query.
* `from_code_point` over a non-integer raised `TypeError`, not Polars' error.
* The sum of a `Null` column was 0, which the cast back to `Null` rejected.
* The harness probed DuckDB's own collections of registered frames; concurrent
  ones could report a comparison as run without Ibex. Excluding them lowers
  the wide survey's SQL comparison counts.

The report now marks `order_only` mismatches. The wide rerun
(`build/survey-wide2/`) had 569 mismatches, 559 of them order only. The count
moves between runs. The other 10 are tie choices, confirmed: 9 in
`test_top_k_df` (two rows tie on a null key) and one in
`test_get_shared_arg_max_same_row_streaming`.

Order triage over 539 captured order-only comparisons: in 537, Polars returned
a different order across five runs (default, in-memory, streaming). The other
2 are right joins without `maintain_order`. Sorted plans differ only within
ties of an unstable sort, or below a join. A random-input check of every join
type with each `maintain_order` matched Polars on the guaranteed side.
`explain()` does not print a join's `maintain_order`, so a probe rule must read
it from the plan visitor.

`lazyframe/test_query_monitoring.py` asserts Polars engine internals; leave it
out of the targets.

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
