# Upstream Polars compatibility target

This optional harness runs **unmodified upstream tests and assertions** from
[Polars 2.2.0](https://github.com/pola-rs/polars/tree/08b2814ce6386c0efe0fea512912353f42a8b7b6/py-polars/tests).
`upstream.json` pins the release commit, the content digest of the complete
Python test tree and its pytest configuration, the test targets,
and query comparisons that must keep passing. Nothing is vendored or rewritten.

The targets are the modules under `tests/unit/{operations,lazyframe,expr,
functions,sql,datatypes,dataframe}` (and `test_schema.py`) with at least one
matching comparison, plus a few single tests elsewhere. This is a compatibility
target, not a claim that all these operations or dtypes are implemented. A full
run takes about seven minutes on a recent desktop.

`excluded_tests` are deselected from the target run, each with its reason:
results that tie or depend on unspecified order in a way no comparison can
check, and tests that fail against Polars itself under the harness.
`lazyframe/test_query_monitoring.py`, which asserts Polars engine internals, is
not a target. Both processes run with `POLARS_MAX_THREADS=4` and a fixed
Hypothesis seed, so query ordinals do not depend on the machine's core count or
on randomly drawn examples.

## Run

Use the Python environment selected for the bridge build:

```bash
.venv/bin/python -m pip install -r python/conformance/requirements.txt
git clone --depth 1 --branch py-2.2.0 https://github.com/pola-rs/polars.git .polars-upstream
git -C .polars-upstream rev-parse HEAD
# Must be 08b2814ce6386c0efe0fea512912353f42a8b7b6.

# Build ibex_pyarrow as described in python/README.md first.
PYTHONPATH=build-release/python:python .venv/bin/python -m conformance.run \
  --upstream .polars-upstream \
  --report-dir build-release/polars-conformance-results
```

A release archive from the same commit also works. The content pin rejects
changed tests, fixtures, or pytest configuration even if Git HEAD is unchanged.
Generated Python bytecode is ignored by the digest.

Every run loads the pytest-xdist plugin, because some upstream modules use its
`xdist_group` marker; tests still run in one process. With the upstream test
dependencies installed, pass `--full-suite` to select the complete test tree and all markers. The adapter
probe still records only explicit lazy collections in test bodies. The full
suite exits unsuccessfully when any intercepted query is unsupported.

For a focused run, repeat `--select` with test files or parametrized node IDs
relative to upstream `py-polars`, for example:

```bash
PYTHONPATH=build-release/python:python .venv/bin/python -m conformance.run \
  --upstream .polars-upstream \
  --select tests/unit/operations/test_select.py \
  --select tests/unit/operations/test_filter.py::test_simplify_expression_lit_true_4376
```

To find a test that hangs, pass `--hang-timeout SECONDS`: pytest then prints
every thread's stack, naming the test, once a single test runs longer than
that (`faulthandler_timeout`). The test keeps running, so stop the run after
the dump.

CTest registration is opt-in; configuration does not download dependencies:

```bash
cmake -S . -B build-release \
  -DIBEX_POLARS_UPSTREAM_DIR="$PWD/.polars-upstream"
ctest --test-dir build-release -R '^ibex_polars_(conformance_harness|upstream)$' \
  --output-on-failure
```

Linux Release CI checks out the exact upstream commit, runs both CTest targets,
and uploads the JSON reports. Other build configurations need no upstream tree.

## What is counted

The runner first executes the original tests against Polars in a separate
process. Only tests whose baseline passes are probed with Ibex. The candidate
process intercepts explicit `LazyFrame.collect` calls during test bodies;
eager operations used to prepare input or expected results stay in Polars.
Each intercepted query runs against the reference engine and `IbexEngine`.
Accepted results are compared for values, names, dtypes, nulls and row order,
then returned to the original upstream assertions. Floating-point tolerances
match the existing engine tests (`rel_tol=1e-12`, `abs_tol=1e-9`). Error cases
must raise the same exception type; the candidate error is passed to upstream
assertions so their message checks also apply.

Query outcomes are:

* **pass**: matching results with observed native execution, or matching errors.
* **unsupported**: `NotImplementedError` before any native execution.
* **mismatch**: different results/errors, unexpected execution failures, or a
  successful result without native execution. A late `NotImplementedError`
  also counts as a mismatch.
* **excluded**: collection modes such as GPU/background/callbacks outside the
  harness's scope.

After a rejection or execution failure, the harness supplies the reference
result solely to continue the test and inspect later queries. That event
remains unsupported or mismatched; it never becomes a passing Ibex query.
This continuation exists only in the harness. The engine has no fallback.

Test outcomes retain this distinction: a test passes only if every intercepted
query passes and its assertions pass. Tests containing both passing and
unsupported queries are unsupported, with their individual results retained.
**Unexercised** means the test never reached an intercepted lazy collection;
eager/Series-only tests, fixture execution and `collect_all` are not Ibex
coverage. Upstream skips and baseline failures are recorded separately.
Unsupported assertions cannot swallow and hide a recorded mismatch.

`report.json` contains test and query counts, node IDs, query ordinals,
rejection reasons, native call counts, dependency versions and the source pin.
The separate `reference.json` and `candidate.json` retain pytest outcomes.
The run fails on mismatches, baseline/collection failures, incomplete runs,
zero passing comparisons, or regressions of previously passing queries in
`required_pass_queries`. Explicitly unsupported features do not fail the run.

Row order is checked wherever the plan specifies it. When a result differs
from Polars only in row order, `conformance/order.py` walks the optimized plan:

* A join, group-by, distinct or `unique` expression without `maintain_order`
  leaves the order unspecified, and the rows are compared as a set.
* A later sort, or a join with `maintain_order="left"` or `"right"`, requires
  its key columns, or that side's columns, in the same sequence. Only rows that
  tie on them may be reordered.
* Everything else stays strict, including plan nodes the walk does not know and
  sorts whose key columns are not in the output.

Such a pass is reported as `matching_unspecified_order` with the columns it
was held to; a reordering the plan does not allow is a mismatch marked
`order_only`. Values, names, dtypes and the row multiset are always checked.

`unordered_tests` names individual tests whose
upstream assertions explicitly ignore order, with the reason recorded in each
report. For tests that mix unordered groups with ordered windows or projections,
the entry lists only the one-based collection ordinals that compare unordered groups.
This covers `test_group_by_cse_alias_26423` (its assertion sets
`check_row_order=False`) and `test_group_by_first_nondet_24278` (it compares only
the sum of collected group indices). The harness still checks the full row
multiset in both cases; unordered grouping can change group order on each run.
There is no blanket sorting or dtype conversion to make comparisons pass.

`unordered_selection_tests` records exact tests that slice an unordered
`unique()` result. Separate Polars executions may select different valid rows.
For the pinned `test_unique_head_tail_26429` input, the harness checks schema,
reference height, distinct selected rows, and membership in the declared
`x=1..5` input domain. Wrong values, duplicate rows, wrong types and wrong row
counts still fail. All other comparisons retain their existing strict checks;
ordered slicing is checked with exact row/value comparisons.

## Initial survey and expansion

See the [unsupported-feature survey](unsupported-survey.md) for grouped
rejection counts, representative blockers, coverage gaps and suggested work.

The initial local survey ran 1,076 upstream tests (3,347 cases excluded by
upstream fast-test marker policy): 16 tests passed through Ibex, 330 contained
unsupported queries, and 730 were unexercised. Across 1,630 intercepted queries,
52 passed, 1,578 were unsupported, and none mismatched. These are observations,
not an overall compatibility percentage. The native test bridge was linked
against the existing release libraries with the branch's borrowed-column
read fixes; CI builds the branch from source.

After adding boundary-only Int32 support, the same survey has 20 passing tests,
326 tests with unsupported queries, and 730 unexercised tests. There are 73
matching queries and 1,557 rejections, with zero mismatches. These newly passing
comparisons are now part of the required regression baseline.

With Float32 input support, matches increase to 76 queries across 23 fully
passing tests, with 1,554 query rejections, 323 unsupported tests and 730
unexercised tests. There are no mismatches in these selected upstream tests.
The engine's documented Float64-intermediate policy can deliberately differ
from Polars' Float32 rounding; dedicated engine tests verify that policy.
The upstream comparisons retain their original strict checks and tolerances.

Adding Int8, Int16, UInt8 and UInt16 support increases matches to 132 queries
across 45 fully passing tests. There are 1,498 query rejections, 301 tests with
unsupported queries and 730 unexercised tests, with zero mismatches. Narrow
arithmetic wraps at its planned width; small-integer sums promote to Int64.
UInt32 and UInt64 inputs remain unsupported. The new matching queries are
included in the required regression baseline.

Basic resident timestamps/durations now use checked Int64 nanosecond storage.
Their dedicated tests cover unit/timezone preservation, nulls, comparisons,
grouping, sorting, min/max and duration sums. The selected upstream survey
remains at 132 matches: temporal cases in those modules now reach unsupported
means, arithmetic, casts or the known timestamp-literal visitor limitation.
No expected results or conformance tolerances were changed.

First/last now use native null-preserving edge reducers by default and the
existing null-skipping reducers for `ignore_nulls=True`. The survey has 339
matching queries across 60 fully passing tests, 1,291 rejections, 286 tests
with unsupported queries and 730 unexercised tests, with zero mismatches or
support regressions. All 207 additional matching queries are required by CI.
This run used a freshly built native bridge and runtime from this branch.
Dedicated tests cover null edges, empty/all-null inputs, NaN, narrow integers,
text/categorical values, dates and temporal units/zones. Null-skipping Date
reductions and Polars expression Slice rewrites remain unsupported; computed
edge inputs are covered with optimizer simplification disabled.

Column non-null counts and column-expression lengths are now translated with
their distinct null policies and UInt32 outputs. The visitor names both forms
`count`; its Boolean option specifies whether nulls are included. Of the 233
previous count rejections, 232 were actually column lengths. After translation,
116 reach unsupported reduction broadcasting, 116 reach `repeat`, and one
reaches an expression Filter. The survey therefore remains at 339 matches and
1,291 rejections, with zero mismatches or support regressions. Dedicated engine
and independent-API tests verify empty/all-null counts, NaN, Boolean false,
computed inputs, grouped counts and output types across supported dtypes.

On 2026-12-01 the pinned selection had 2,319 matching queries across 549
fully passing tests, with 1,200 rejections, 491 tests with unsupported queries
and 1,044 unexercised tests, and zero mismatches. All 2,319 matching queries,
802 more than before, are now in `required_pass_queries`.
Numeric quantiles add `test_group_by_shorthand_quantile` (2,320 required). String extraction, per-row replacement, Unicode code points,
padding, and Parquet regex filtering bring the required baseline to 2,348 queries. Scalar projections and resident
Null columns add eight required comparisons, bringing the total to 2,356.
Mixed-precision timestamp and duration comparisons add 20, for 2,376 required queries. Timestamped Parquet filtering and multi-file timezone normalization add seven, bringing the baseline to 2,383.
Duration scaling and compound timestamp offsets add four required queries (2,387 total).
Fixed-width timestamp groups add 14 required comparisons, bringing the baseline to 2,401.
Backward as-of join coverage adds 326 required comparisons, for a total of 2,727. Date indices in backward as-of joins add another 17, bringing the baseline to 2,744.
Forward as-of joins and shared improvements to tolerance and batch ordering add
263 required comparisons, bringing the baseline to 3,007. Null right keys across
quote batches add six forward and six backward comparisons, for 3,019 total. Native nearest joins
add 270 required comparisons, bringing the baseline to 3,289.

On 2026-12-03 the targets grew to 146 whole modules of the wide selection, and
the required baseline from 3,289 to 12,228 comparisons. Not required, although
they pass: property tests (their examples may differ between Python versions),
tests whose query sequence differed between four runs, and comparisons of a
slice taken from rows in no specified order.

Expand `targets` to more upstream modules or use `--select` to investigate.
When support improves, add newly passing query ordinals from the report to
`required_pass_queries` so that losing support fails CI rather than silently
becoming another rejection. Do not weaken upstream expected results or mark
an accepted mismatch as unsupported. A Polars version upgrade requires a
reviewed adapter update, new source/dependency pins, and a fresh baseline.

The harness bookkeeping tests run with:

```bash
PYTHONPATH=build-release/python:python .venv/bin/python python/test_polars_conformance.py
```


For the two upstream unseeded rolling-rank cases, the recorder compares the
input and the min/max tie ranks exactly. It checks each random rank against
those bounds and compares schemas and null positions. Seeded draws have exact
parity checks in `python/test_ibex_polars.py`.
